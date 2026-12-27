package sdk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWorkerLogsOmitPrivateData(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   []string
	}{
		{502, "private-proxy-body", []string{"status=502"}},
		{200, `{"code":10003,"request_id":"req_ABC123","message":"private-message","data":{"errors":[{"field":"private-field","message":"private-detail"}]}}`, []string{"status=200", "code=10003", "request_id=req_ABC123"}},
		{200, `{"code":15001,"request_id":"req_bad\nprivate-injected","message":"private-message"}`, []string{"code=15001"}},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		}))
		var buf bytes.Buffer
		c := NewTestClient(srv.URL+"/private-path", "private-key")
		c.SetLogger(slog.New(slog.NewTextHandler(&buf, nil)))
		c.workflows["private-type"] = map[string]ActivityFunc{"private-step": func(context.Context, *StepContext) (any, error) { panic("private-panic") }}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_ = c.RunWorker(ctx, 1)
		c.runStep(context.Background(), &polledTask{WorkflowType: "private-type", StepName: "private-step", WorkflowID: "private-run"})
		err := c.report(context.Background(), map[string]any{"action": "fail"})
		srv.Close()
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Body != tc.body {
			t.Fatal("caller lost response details")
		}
		if strings.Contains(buf.String(), "private-") {
			t.Error("worker logged private data")
		}
		for _, want := range tc.want {
			if !strings.Contains(buf.String(), want) {
				t.Errorf("missing diagnostic %s", want)
			}
		}
	}
}
