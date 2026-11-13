package feeds

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/config"
	"github.com/jaisato/rodalies-pulse/ingestion-go/internal/gtfsrt"
)

type Poller struct {
	cfg              config.Config
	httpClient       *http.Client
	mu               sync.Mutex
	cachedWeather    []map[string]any
	weatherFetchedAt time.Time
}

func NewPoller(cfg config.Config) *Poller {
	return &Poller{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 12 * time.Second},
	}
}

type Batch struct {
	TripUpdates []map[string]any
	Alerts      []map[string]any
	Weather     []map[string]any
}

func (p *Poller) Collect(ctx context.Context, now time.Time) (Batch, error) {
	if p.cfg.IngestionMode == "replay" {
		return p.collectReplay(now)
	}
	return p.collectLive(ctx, now)
}

func (p *Poller) collectReplay(now time.Time) (Batch, error) {
	trips, err := readJSONL(filepath.Join(p.cfg.ReplayDir, "trip_updates.jsonl"))
	if err != nil {
		return Batch{}, err
	}
	ingestISO := now.UTC().Format(time.RFC3339)
	for _, rec := range trips {
		if rawTrip, ok := rec["trip_id"].(string); ok {
			rec["trip_id"] = strings.TrimSpace(rawTrip)
		}
		rec["ingested_at"] = ingestISO
	}

	alerts, err := readJSONL(filepath.Join(p.cfg.ReplayDir, "service_alerts.jsonl"))
	if err != nil {
		return Batch{}, err
	}
	weather, err := readJSONL(filepath.Join(p.cfg.ReplayDir, "aemet_weather.jsonl"))
	if err != nil {
		return Batch{}, err
	}
	return Batch{
		TripUpdates: trips,
		Alerts:      alerts,
		Weather:     weather,
	}, nil
}

func (p *Poller) collectLive(ctx context.Context, now time.Time) (Batch, error) {
	var out Batch

	// 1. Official Renfe GTFS-RT trip_updates.pb (public CC BY 4.0, no API key required)
	tuBytes, err := p.httpGetBytes(ctx, p.cfg.RenfeTripUpdatesURL, nil)
	if err != nil {
		return out, fmt.Errorf("fetch renfe trip_updates.pb: %w", err)
	}
	parsedTU, err := gtfsrt.ParseTripUpdatesFeed(tuBytes, p.cfg.NucleoFilter, now)
	if err != nil {
		return out, fmt.Errorf("decode renfe trip_updates.pb: %w", err)
	}
	for _, u := range parsedTU {
		m, _ := structToMap(u)
		out.TripUpdates = append(out.TripUpdates, m)
	}

	// 2. Official Renfe GTFS-RT alerts.pb (public CC BY 4.0)
	alertBytes, err := p.httpGetBytes(ctx, p.cfg.RenfeAlertsURL, nil)
	if err == nil {
		if parsedAlerts, pErr := gtfsrt.ParseAlertsFeed(alertBytes, p.cfg.NucleoFilter, now); pErr == nil {
			for _, a := range parsedAlerts {
				m, _ := structToMap(a)
				out.Alerts = append(out.Alerts, m)
			}
		}
	}

	// 3. Optional TMB iTransit alerts (enabled automatically when TMB_APP_ID & TMB_APP_KEY are configured)
	if p.cfg.TMBAppID != "" && !strings.HasPrefix(p.cfg.TMBAppID, "CHANGE_ME") &&
		p.cfg.TMBAppKey != "" && !strings.HasPrefix(p.cfg.TMBAppKey, "CHANGE_ME") {
		if tmbAlerts, tErr := p.fetchTMBAlerts(ctx, now); tErr == nil {
			out.Alerts = append(out.Alerts, tmbAlerts...)
		} else {
			slog.Warn("tmb live fetch skipped", "reason", tErr.Error())
		}
	}

	// 4. Optional AEMET OpenData 2-step API (enabled automatically when AEMET_API_KEY is configured)
	if p.cfg.AEMETAPIKey != "" && !strings.HasPrefix(p.cfg.AEMETAPIKey, "CHANGE_ME") {
		if obs, wErr := p.fetchAEMETObservations(ctx, now); wErr == nil {
			out.Weather = append(out.Weather, obs...)
		} else {
			slog.Warn("aemet live fetch skipped", "reason", wErr.Error())
		}
	}

	return out, nil
}

type tmbAlertItem struct {
	ID          string `json:"id"`
	ChannelName string `json:"channelName"`
	Text        string `json:"text"`
	HeaderCa    string `json:"headerCa"`
	TextCa      string `json:"textCa"`
}

func (p *Poller) fetchTMBAlerts(ctx context.Context, now time.Time) ([]map[string]any, error) {
	sep := "?"
	if strings.Contains(p.cfg.TMBAlertsURL, "?") {
		sep = "&"
	}
	fullURL := fmt.Sprintf("%s%sapp_id=%s&app_key=%s", p.cfg.TMBAlertsURL, sep, p.cfg.TMBAppID, p.cfg.TMBAppKey)
	raw, err := p.httpGetBytes(ctx, fullURL, nil)
	if err != nil {
		return nil, err
	}
	var payload struct {
		Alerts []tmbAlertItem `json:"alerts"`
		Data   struct {
			Alerts []tmbAlertItem `json:"alerts"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	items := payload.Alerts
	if len(items) == 0 {
		items = payload.Data.Alerts
	}
	ts := now.UTC().Format(time.RFC3339)
	var res []map[string]any
	for _, item := range items {
		txt := strings.TrimSpace(item.Text)
		if txt == "" {
			txt = strings.TrimSpace(item.TextCa)
		}
		if txt == "" {
			txt = strings.TrimSpace(item.HeaderCa)
		}
		if txt == "" {
			continue
		}
		res = append(res, map[string]any{
			"alert_id":            "TMB_" + nonEmpty(item.ID, fmt.Sprintf("%d", len(res)+1)),
			"provider":            "TMB_ITRANSIT",
			"route_id":            nonEmpty(item.ChannelName, "TMB"),
			"stop_id":             nil,
			"cause":               "OTHER_CAUSE",
			"severity":            "INFO",
			"description_text":    txt,
			"active_period_start": ts,
			"feed_timestamp":      ts,
			"ingested_at":         ts,
		})
	}
	return res, nil
}

func (p *Poller) fetchAEMETObservations(ctx context.Context, now time.Time) ([]map[string]any, error) {
	p.mu.Lock()
	if len(p.cachedWeather) > 0 && now.Sub(p.weatherFetchedAt) < 10*time.Minute {
		cached := make([]map[string]any, 0, len(p.cachedWeather))
		for _, rec := range p.cachedWeather {
			clone := make(map[string]any, len(rec))
			for k, v := range rec {
				clone[k] = v
			}
			clone["ingested_at"] = now.UTC().Format(time.RFC3339)
			cached = append(cached, clone)
		}
		p.mu.Unlock()
		return cached, nil
	}
	p.mu.Unlock()

	stations := map[string]string{
		"0076":  "Barcelona-Aeroport El Prat",
		"0200E": "Barcelona-Observatori Fabra",
		"0252D": "Cabrils / Mataró Costa",
		"0367":  "Vic / Vallès Interior",
	}
	var out []map[string]any
	var lastErr error
	headers := map[string]string{"api_key": p.cfg.AEMETAPIKey}

	for stID, stName := range stations {
		metaURL := fmt.Sprintf("%s/observacion/convencional/datos/estacion/%s", strings.TrimRight(p.cfg.AEMETBaseURL, "/"), stID)
		metaRaw, err := p.httpGetBytes(ctx, metaURL, headers)
		if err != nil {
			lastErr = err
			continue
		}
		var step1 struct {
			Estado int    `json:"estado"`
			Datos  string `json:"datos"`
		}
		if err := json.Unmarshal(metaRaw, &step1); err != nil || step1.Datos == "" {
			if step1.Estado != 0 && step1.Estado != 200 {
				lastErr = fmt.Errorf("AEMET metadata status=%d for station %s", step1.Estado, stID)
			}
			continue
		}
		obsRaw, err := p.httpGetBytes(ctx, step1.Datos, nil)
		if err != nil {
			lastErr = err
			continue
		}
		// AEMET step-2 JSON payloads are frequently ISO-8859-15 encoded; sanitize before JSON decode.
		cleanJSON := gtfsrt.SanitizeWireString(obsRaw, true)
		var rows []struct {
			Idema string  `json:"idema"`
			Fint  string  `json:"fint"`
			Prec  float64 `json:"prec"`
			Vvmax float64 `json:"vv"`
			Ta    float64 `json:"ta"`
		}
		if err := json.Unmarshal([]byte(cleanJSON), &rows); err != nil || len(rows) == 0 {
			continue
		}
		latest := rows[len(rows)-1]
		obsTS := now.UTC().Format(time.RFC3339)
		if parsed, pErr := time.Parse("2006-01-02T15:04:05", latest.Fint); pErr == nil {
			obsTS = parsed.UTC().Format(time.RFC3339)
		}
		out = append(out, map[string]any{
			"observation_id": fmt.Sprintf("AEMET-%s-%d", stID, now.Unix()),
			"station_id":     stID,
			"station_name":   stName,
			"precip_mm":      latest.Prec,
			"wind_gust_kmh":  latest.Vvmax * 3.6, // m/s -> km/h
			"temp_c":         latest.Ta,
			"observed_at":    obsTS,
			"ingested_at":    now.UTC().Format(time.RFC3339),
		})
	}
	if len(out) == 0 && lastErr != nil {
		return nil, lastErr
	}
	if len(out) > 0 {
		p.mu.Lock()
		p.cachedWeather = out
		p.weatherFetchedAt = now
		p.mu.Unlock()
	}
	return out, nil
}

func redactURL(raw string) string {
	if idx := strings.IndexByte(raw, '?'); idx >= 0 {
		return raw[:idx]
	}
	return raw
}

func (p *Poller) httpGetBytes(ctx context.Context, url string, headers map[string]string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "rodalies-pulse/0.1 (CC-BY-4.0 civic lakehouse)")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request failed for %s", redactURL(url))
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, redactURL(url))
	}
	return io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
}

func readJSONL(path string) ([]map[string]any, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open replay file %s: %w", path, err)
	}
	defer f.Close()

	var rows []map[string]any
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 2*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			return nil, fmt.Errorf("decode replay JSONL %s: %w", path, err)
		}
		rows = append(rows, m)
	}
	return rows, scanner.Err()
}

func structToMap(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	err = json.Unmarshal(raw, &m)
	return m, err
}

func nonEmpty(val, fallback string) string {
	if strings.TrimSpace(val) == "" {
		return fallback
	}
	return val
}
