package sdk_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	sdk "github.com/pitonflow/piton-go"
)

func TestWorkflowKeyLimit(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeOK(w, map[string]any{"run_id": "ok"})
	}))
	defer srv.Close()
	c := sdk.NewTestClient(srv.URL, "")
	key := strings.Repeat("a0", 128)
	if _, _, err := c.StartWorkflow(t.Context(), "order", key, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.StartWorkflow(t.Context(), "order", " "+key, nil); err == nil || !strings.Contains(err.Error(), "256") || calls.Load() != 1 {
		t.Fatal("expected local rejection before HTTP")
	}
}
