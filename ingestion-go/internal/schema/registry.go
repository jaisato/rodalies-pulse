package schema

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type RegistryClient struct {
	baseURL    string
	httpClient *http.Client
	mu         sync.RWMutex
	cache      map[string]int
}

func NewRegistryClient(baseURL string) *RegistryClient {
	return &RegistryClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{Timeout: 8 * time.Second},
		cache:      make(map[string]int),
	}
}

type registerPayload struct {
	Schema     string `json:"schema"`
	SchemaType string `json:"schemaType"`
}

type registerResponse struct {
	ID int `json:"id"`
}

func (r *RegistryClient) RegisterAvroSchemaFile(ctx context.Context, subject, avscPath string) (int, error) {
	r.mu.RLock()
	if id, ok := r.cache[subject]; ok {
		r.mu.RUnlock()
		return id, nil
	}
	r.mu.RUnlock()

	raw, err := os.ReadFile(avscPath)
	if err != nil {
		return 0, fmt.Errorf("read avro schema %s: %w", avscPath, err)
	}

	bodyBytes, err := json.Marshal(registerPayload{
		Schema:     string(raw),
		SchemaType: "AVRO",
	})
	if err != nil {
		return 0, err
	}

	endpoint := fmt.Sprintf("%s/subjects/%s/versions", r.baseURL, subject)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("schema registry POST %s: %w", endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("schema registry returned HTTP %d for subject %s", resp.StatusCode, subject)
	}

	var parsed registerResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return 0, fmt.Errorf("decode schema registry response: %w", err)
	}

	r.mu.Lock()
	r.cache[subject] = parsed.ID
	r.mu.Unlock()
	return parsed.ID, nil
}
