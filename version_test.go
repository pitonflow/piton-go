package sdk_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	sdk "github.com/pitonflow/piton-go"
)

func TestClientVersionedRegisterPollStartAndAlias(t *testing.T) {
	var (
		mu          sync.Mutex
		registered  map[string]any
		pollBody    map[string]any
		startedBody map[string]any
		aliasPath   string
		aliasBody   map[string]any
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		switch r.URL.Path {
		case "/api/v1/workflows":
			mu.Lock()
			registered = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"type":"order","version":"v2","fingerprint":"fp2","steps":1}`))
		case "/api/v1/workflows/order/aliases/canary":
			mu.Lock()
			aliasPath = r.Method + " " + r.URL.Path
			aliasBody = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"alias":"canary","version":"v2"}`))
		case "/api/v1/runs":
			mu.Lock()
			startedBody = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"run_id":"wf-2","activated":true}`))
		case "/api/v1/workers/poll":
			mu.Lock()
			pollBody = body
			mu.Unlock()
			cancel()
			writeOK(w, json.RawMessage(`{"task":null}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := sdk.NewClientAt(srv.URL, "ptn_key")
	promote := false
	err := client.RegisterWorkflow(ctx, sdk.Workflow{
		Type:    "order",
		Version: "v2",
		Promote: &promote,
		Steps: []sdk.Step{{
			Name:     "a",
			Activity: func(context.Context, *sdk.StepContext) (any, error) { return "ok", nil },
		}},
	})
	if err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}
	if err := client.SetAlias(ctx, "order", "canary", "v2"); err != nil {
		t.Fatalf("SetAlias: %v", err)
	}
	if _, _, err := client.StartWorkflow(ctx, "order", "k1", nil, sdk.WithAlias("canary")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	_ = client.RunWorker(ctx, 1)

	mu.Lock()
	defer mu.Unlock()
	if registered["version"] != "v2" || registered["promote"] != false {
		t.Fatalf("unexpected register payload: %#v", registered)
	}
	if aliasPath != "PUT /api/v1/workflows/order/aliases/canary" || aliasBody["version"] != "v2" {
		t.Fatalf("unexpected alias call: %s %#v", aliasPath, aliasBody)
	}
	if startedBody["alias"] != "canary" {
		t.Fatalf("unexpected start payload: %#v", startedBody)
	}
	defs, ok := pollBody["definitions"].([]any)
	if !ok || len(defs) != 1 {
		t.Fatalf("expected poll definitions, got: %#v", pollBody)
	}
	first, _ := defs[0].(map[string]any)
	if first["type"] != "order" || first["version"] != "v2" {
		t.Fatalf("unexpected poll definition entry: %#v", first)
	}
}

func TestV1PrefixEscapedSegmentsAndRunWire(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.Method+" "+r.URL.EscapedPath())
		if r.Header.Get("X-Tenant-ID") != "" {
			t.Error("SDK must not send X-Tenant-ID")
		}
		switch r.URL.Path {
		case "/proxy/api/v1/runs":
			writeOK(w, json.RawMessage(`{"run_id":"run-1","activated":true}`))
		case "/proxy/api/v1/runs/id/part":
			writeOK(w, json.RawMessage(`{"run":{"run_id":"id/part"},"attempts":[]}`))
		default:
			writeOK(w, json.RawMessage(`{}`))
		}
	}))
	defer srv.Close()

	client := sdk.NewClientAt(srv.URL+"/proxy/api/v1", "key")
	if err := client.SetAlias(context.Background(), "order/blue", "canary?", "v2"); err != nil {
		t.Fatal(err)
	}
	id, _, err := client.StartWorkflow(context.Background(), "order/blue", "business/key", nil)
	if err != nil || id != "run-1" {
		t.Fatalf("start = %q, %v", id, err)
	}
	if _, err := client.GetWorkflow(context.Background(), "id/part"); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"PUT /proxy/api/v1/workflows/order%2Fblue/aliases/canary%3F",
		"POST /proxy/api/v1/runs",
		"GET /proxy/api/v1/runs/id%2Fpart",
	}
	for i, path := range want {
		if paths[i] != path {
			t.Fatalf("paths = %v; want %v", paths, want)
		}
	}
}
