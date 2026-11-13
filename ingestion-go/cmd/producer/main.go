package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/config"
	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/contracts"
	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/feeds"
	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/publisher"
	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/schema"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.FromEnv()
	if err != nil {
		slog.Error("invalid producer configuration", "err", err)
		os.Exit(1)
	}

	tuSpec, err := contracts.LoadContract(filepath.Join(cfg.ContractsDir, "trip_updates.yaml"))
	if err != nil {
		slog.Error("load trip_updates contract failed", "err", err)
		os.Exit(1)
	}
	alSpec, err := contracts.LoadContract(filepath.Join(cfg.ContractsDir, "service_alerts.yaml"))
	if err != nil {
		slog.Error("load service_alerts contract failed", "err", err)
		os.Exit(1)
	}
	wxSpec, err := contracts.LoadContract(filepath.Join(cfg.ContractsDir, "weather_observations.yaml"))
	if err != nil {
		slog.Error("load weather contract failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sr := schema.NewRegistryClient(cfg.SchemaRegistryURL)
	tuSchemaID, err := sr.RegisterAvroSchemaFile(ctx, cfg.TopicTripUpdates+"-value", filepath.Join(cfg.SchemasDir, "trip_update.avsc"))
	if err != nil {
		slog.Warn("schema registry unavailable at startup; continuing with schema_id=0", "err", err)
	}
	alSchemaID, _ := sr.RegisterAvroSchemaFile(ctx, cfg.TopicServiceAlerts+"-value", filepath.Join(cfg.SchemasDir, "service_alert.avsc"))
	wxSchemaID, _ := sr.RegisterAvroSchemaFile(ctx, cfg.TopicWeather+"-value", filepath.Join(cfg.SchemasDir, "weather_observation.avsc"))

	poller := feeds.NewPoller(cfg)
	pub := publisher.NewKafkaGovernedPublisher(cfg.KafkaBrokers, cfg.ServiceName)
	defer pub.Close()

	slog.Info("rodalies-pulse Go producer started",
		"mode", cfg.IngestionMode,
		"nucleo_filter", cfg.NucleoFilter,
		"brokers", cfg.KafkaBrokers,
	)

	runCycle := func() {
		now := time.Now().UTC()
		batch, cErr := poller.Collect(ctx, now)
		if cErr != nil {
			slog.Error("feed collection failed", "err", cErr)
			return
		}
		tuStats, pErr := pub.PublishGovernedBatch(ctx, tuSpec, tuSchemaID, "trip_id", batch.TripUpdates, now)
		if pErr != nil {
			slog.Error("publish trip_updates failed", "err", pErr)
			return
		}
		alStats, _ := pub.PublishGovernedBatch(ctx, alSpec, alSchemaID, "route_id", batch.Alerts, now)
		wxStats, _ := pub.PublishGovernedBatch(ctx, wxSpec, wxSchemaID, "station_id", batch.Weather, now)

		slog.Info("governed ingestion cycle completed",
			"trip_updates_valid", tuStats.ValidPublished,
			"trip_updates_dlq", tuStats.DLQQuarantined,
			"alerts_valid", alStats.ValidPublished,
			"weather_valid", wxStats.ValidPublished,
		)
	}

	runCycle()
	if cfg.OneShot {
		return
	}

	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			slog.Info("shutting down Go producer")
			return
		case <-ticker.C:
			runCycle()
		}
	}
}
