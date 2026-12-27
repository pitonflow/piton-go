package sdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"
	"time"

	sdk "github.com/pitonflow/piton-go"
)

func TestClientRegisterStartPollAndReport(t *testing.T) {
	var (
		mu          sync.Mutex
		registered  map[string]any
		startedBody map[string]any
		reports     []map[string]any
		pollCount   int
		workerID    string
		authHeaders []string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if got := r.UserAgent(); got != "Piton-Go-SDK/0.0.0-dev" {
			t.Errorf("%s %s User-Agent = %q", r.Method, r.URL.Path, got)
		}
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		mu.Unlock()

		var body map[string]any
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}

		switch r.URL.Path {
		case "/api/v1/workflows":
			mu.Lock()
			registered = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"type":"order_flow"}`))

		case "/api/v1/runs":
			mu.Lock()
			startedBody = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"run_id":"wf-1","activated":true}`))

		case "/api/v1/runs/wf-1":
			writeOK(w, json.RawMessage(`{"run":{"run_id":"wf-1","status":"completed"},"attempts":[]}`))

		case "/api/v1/runs/wf-1/signal":
			writeOK(w, json.RawMessage(`{"activated":true}`))

		case "/api/v1/runs/wf-1/replay":
			writeOK(w, json.RawMessage(`{"activated":true}`))

		case "/api/v1/runs/wf-1/cancel":
			writeOK(w, json.RawMessage(`{"canceled":true,"status":"canceled"}`))

		case "/api/v1/workers/poll":
			mu.Lock()
			if _, present := body["hostname"]; present {
				t.Error("poll must omit hostname")
			}
			id, _ := body["worker_id"].(string)
			if matched, _ := regexp.MatchString("^go-[0-9a-f]{32}$", id); !matched {
				t.Error("expected an opaque Go worker ID")
			}
			if pollCount > 0 && id != workerID {
				t.Error("worker ID changed between polls")
			}
			workerID = id
			pollCount++
			n := pollCount
			mu.Unlock()
			switch n {
			case 1:
				writeOK(w, json.RawMessage(`{"task":{"run_id":"wf-1","type":"order_flow","workflow_key":"order:1","claim_token":"tok-1","step_index":0,"step_name":"charge","attempt":1,"timeout_ms":5000,"input":{"amount":42}}}`))
			case 2:
				writeOK(w, json.RawMessage(`{"task":{"run_id":"wf-1","type":"order_flow","workflow_key":"order:1","claim_token":"tok-2","step_index":1,"step_name":"approve","attempt":1,"timeout_ms":5000}}`))
			case 3:
				writeOK(w, json.RawMessage(`{"task":{"run_id":"wf-1","type":"order_flow","workflow_key":"order:1","claim_token":"tok-3","step_index":2,"step_name":"fail_once","attempt":1,"timeout_ms":5000}}`))
			default:
				writeOK(w, json.RawMessage(`{"task":null}`))
			}

		case "/api/v1/workers/report":
			mu.Lock()
			reports = append(reports, body)
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"ok":true}`))

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := sdk.NewTestClient(srv.URL, "ptn_test_key")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := client.RegisterWorkflow(ctx, sdk.Workflow{
		Type: "order_flow",
		Steps: []sdk.Step{
			{
				Name:     "charge",
				Timeout:  5 * time.Second,
				MaxRetry: 1,
				Activity: func(_ context.Context, sc *sdk.StepContext) (any, error) {
					return map[string]any{"charged": sc.Input["amount"]}, nil
				},
			},
			{
				Name:      "approve",
				DependsOn: []string{"charge"},
				Activity: func(_ context.Context, _ *sdk.StepContext) (any, error) {
					return sdk.WaitForSignal("approval", "order:1", 1, map[string]any{"stage": "wait"}), nil
				},
			},
			{
				Name:      "fail_once",
				DependsOn: []string{"approve"},
				Activity: func(_ context.Context, _ *sdk.StepContext) (any, error) {
					defer cancel()
					return nil, sdk.NonRetryable(errors.New("invalid card"))
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	id, activated, err := client.StartWorkflow(ctx, "order_flow", "order:1", map[string]any{"amount": 42}, sdk.WithPriority(sdk.PriorityHigh))
	if err != nil || id != "wf-1" || !activated {
		t.Fatalf("StartWorkflow = (%q, %v, %v)", id, activated, err)
	}

	got, err := client.GetWorkflow(ctx, "wf-1")
	if err != nil || got["run"] == nil {
		t.Fatalf("GetWorkflow = (%v, %v)", got, err)
	}

	if ok, err := client.DeliverSignal(ctx, "wf-1", "approval", "order:1", 1); err != nil || !ok {
		t.Fatalf("DeliverSignal = (%v, %v)", ok, err)
	}
	if ok, err := client.ReplayWorkflow(ctx, "wf-1"); err != nil || !ok {
		t.Fatalf("ReplayWorkflow = (%v, %v)", ok, err)
	}
	if canceled, status, err := client.CancelWorkflow(ctx, "wf-1"); err != nil || !canceled || status != "canceled" {
		t.Fatalf("CancelWorkflow = (%v, %q, %v)", canceled, status, err)
	}

	_ = client.RunWorker(ctx, 1)

	mu.Lock()
	defer mu.Unlock()
	if registered["type"] != "order_flow" {
		t.Fatalf("unexpected registered workflow: %v", registered)
	}
	if startedBody["priority"] != "high" {
		t.Fatalf("started priority = %v, want high", startedBody["priority"])
	}
	if len(reports) != 3 {
		t.Fatalf("expected 3 reports, got %d: %v", len(reports), reports)
	}
	for _, report := range reports {
		if report["run_id"] != "wf-1" || report["workflow_id"] != nil {
			t.Fatalf("report must name run_id, got %v", report)
		}
	}
	if reports[0]["action"] != "complete" {
		t.Errorf("report[0] action = %v, want complete", reports[0]["action"])
	}
	if reports[1]["action"] != "wait_signal" || reports[1]["signal_type"] != "approval" {
		t.Errorf("report[1] = %v, want wait_signal", reports[1])
	}
	if reports[2]["action"] != "fail" || reports[2]["non_retryable"] != true || reports[2]["error"] != nil {
		t.Errorf("report[2] = %v, want non_retryable failed", reports[2])
	}
	for _, h := range authHeaders {
		if h != "Bearer ptn_test_key" {
			t.Errorf("unexpected Authorization header %q", h)
		}
	}
}

// A panic fails its step, can be retried, and leaves the worker running.
func TestPanicFailsOnlyItsStep(t *testing.T) {
	var (
		mu      sync.Mutex
		polls   int
		reports []map[string]any
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/v1/workers/poll":
			polls++
			step := map[int]string{1: "explode", 2: "work"}[polls]
			if step == "" {
				writeOK(w, json.RawMessage(`{"task":null}`))
				return
			}
			writeOK(w, json.RawMessage(`{"task":{"run_id":"wf-1","type":"t","claim_token":"tok","step_index":3,"step_name":"`+step+`"}}`))
		case "/api/v1/workers/report":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			reports = append(reports, body)
			if len(reports) == 2 {
				cancel()
			}
			writeOK(w, json.RawMessage(`{"ok":true}`))
		default:
			writeOK(w, json.RawMessage(`{}`))
		}
	}))
	defer srv.Close()

	client := sdk.NewTestClient(srv.URL, "")
	if err := client.RegisterWorkflow(ctx, sdk.Workflow{Type: "t", Steps: []sdk.Step{
		{Name: "explode", Activity: func(context.Context, *sdk.StepContext) (any, error) { panic("boom") }},
		{Name: "work", Activity: func(context.Context, *sdk.StepContext) (any, error) { return "done", nil }},
	}}); err != nil {
		t.Fatal(err)
	}
	_ = client.RunWorker(ctx, 1)

	mu.Lock()
	defer mu.Unlock()
	if len(reports) != 2 {
		t.Fatalf("reports = %v, want one for each step", reports)
	}
	first := reports[0]
	if first["action"] != "fail" || first["error"] != nil || first["non_retryable"] != false {
		t.Errorf("report of the panic = %v, want a failure that can be retried", first)
	}
	if first["run_id"] != "wf-1" || first["claim_token"] != "tok" || first["step_index"] != float64(3) {
		t.Errorf("report of the panic = %v, want it to name the step", first)
	}
	if reports[1]["action"] != "complete" || reports[1]["output"] != "done" {
		t.Errorf("next report = %v, want completed", reports[1])
	}
}
