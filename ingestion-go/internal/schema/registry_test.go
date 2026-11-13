package schema

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestRegisterAvroSchemaFileCachesSubjectID(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_ = json.NewEncoder(w).Encode(map[string]int{"id": 42})
	}))
	defer srv.Close()

	tmpFile := filepath.Join(t.TempDir(), "test.avsc")
	if err := os.WriteFile(tmpFile, []byte(`{"type":"record","name":"T","fields":[{"name":"id","type":"string"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	client := NewRegistryClient(srv.URL)
	id1, err := client.RegisterAvroSchemaFile(context.Background(), "rodalies.raw.trip_updates-value", tmpFile)
	if err != nil || id1 != 42 {
		t.Fatalf("RegisterAvroSchemaFile() = (%d, %v), want (42, nil)", id1, err)
	}
	id2, err := client.RegisterAvroSchemaFile(context.Background(), "rodalies.raw.trip_updates-value", tmpFile)
	if err != nil || id2 != 42 || calls != 1 {
		t.Fatalf("expected cached schema ID with 1 HTTP call, got id=%d calls=%d err=%v", id2, calls, err)
	}
}
