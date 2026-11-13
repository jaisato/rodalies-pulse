package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	IngestionMode        string
	PollInterval         time.Duration
	NucleoFilter         string
	RenfeTripUpdatesURL  string
	RenfeAlertsURL       string
	TMBAlertsURL         string
	AEMETBaseURL         string
	AEMETAPIKey          string
	TMBAppID             string
	TMBAppKey            string
	KafkaBrokers         []string
	SchemaRegistryURL    string
	TopicTripUpdates     string
	TopicServiceAlerts   string
	TopicWeather         string
	TopicDLQ             string
	ContractsDir         string
	SchemasDir           string
	ReplayDir            string
	OneShot              bool
	ServiceName          string
}

func FromEnv() (Config, error) {
	pollSec := envInt("POLL_INTERVAL_SECONDS", 15)
	cfg := Config{
		IngestionMode:       strings.ToLower(envStr("INGESTION_MODE", "replay")),
		PollInterval:        time.Duration(pollSec) * time.Second,
		NucleoFilter:        envStr("NUCLEO_FILTER", "51"),
		RenfeTripUpdatesURL: envStr("RENFE_TRIP_UPDATES_URL", "https://gtfsrt.renfe.com/trip_updates.pb"),
		RenfeAlertsURL:      envStr("RENFE_ALERTS_URL", "https://gtfsrt.renfe.com/alerts.pb"),
		TMBAlertsURL:        envStr("TMB_ALERTS_URL", "https://api.tmb.cat/v1/itransit/bus/alerts"),
		AEMETBaseURL:        envStr("AEMET_BASE_URL", "https://opendata.aemet.es/opendata/api"),
		AEMETAPIKey:         envStr("AEMET_API_KEY", ""),
		TMBAppID:            envStr("TMB_APP_ID", ""),
		TMBAppKey:           envStr("TMB_APP_KEY", ""),
		KafkaBrokers:        strings.Split(envStr("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"), ","),
		SchemaRegistryURL:   envStr("SCHEMA_REGISTRY_URL", "http://127.0.0.1:18082"),
		TopicTripUpdates:    envStr("KAFKA_TOPIC_TRIP_UPDATES", "rodalies.raw.trip_updates"),
		TopicServiceAlerts:  envStr("KAFKA_TOPIC_ALERTS", "rodalies.raw.service_alerts"),
		TopicWeather:        envStr("KAFKA_TOPIC_WEATHER", "rodalies.raw.weather"),
		TopicDLQ:            envStr("KAFKA_TOPIC_DLQ", "rodalies.dlq.events"),
		ContractsDir:        envStr("CONTRACTS_DIR", "../contracts"),
		SchemasDir:          envStr("SCHEMAS_DIR", "../schemas"),
		ReplayDir:           envStr("REPLAY_DIR", "../data/replay"),
		OneShot:             envStr("PRODUCER_ONESHOT", "false") == "true",
		ServiceName:         envStr("OTEL_SERVICE_NAME", "rodalies-pulse-producer"),
	}

	if cfg.IngestionMode != "replay" && cfg.IngestionMode != "live" {
		return Config{}, fmt.Errorf("unsupported INGESTION_MODE %q (expected replay or live)", cfg.IngestionMode)
	}
	if strings.Contains(strings.ToLower(cfg.RenfeTripUpdatesURL), "flota.json") ||
		strings.Contains(strings.ToLower(cfg.RenfeAlertsURL), "flota.json") {
		return Config{}, fmt.Errorf("compliance policy violation: undocumented flota.json endpoint is forbidden; use official GTFS-RT .pb feeds")
	}
	return cfg, nil
}

func envStr(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := envStr(key, "")
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}
	return parsed
}
