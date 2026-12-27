package sdk

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHeartbeatStopsWhenStepTimeoutExpires(t *testing.T) {
	var heartbeats atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/workers/heartbeat":
			heartbeats.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"message":"ok","data":{"renewed":true}}`))
		case "/api/v1/workers/report":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"message":"ok","data":{"status":"running","revision":2}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := NewTestClient(srv.URL, "ptn_key")
	c.heartbeatInterval = 15 * time.Millisecond

	releaseHandler := make(chan struct{})
	c.workflows["stuck"] = map[string]ActivityFunc{
		"hang": func(_ context.Context, _ *StepContext) (any, error) {
			// Deliberately ignore stepCtx cancellation to simulate a deadlocked handler.
			<-releaseHandler
			return nil, nil
		},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.executeTask(context.Background(), &polledTask{
			WorkflowID:   "wf-1",
			WorkflowType: "stuck",
			ClaimToken:   "tok-1",
			StepIndex:    0,
			StepName:     "hang",
			TimeoutMS:    60,
		})
	}()

	// Wait past the 60ms timeout, snapshot count, then verify no more heartbeats fire.
	time.Sleep(110 * time.Millisecond)
	afterTimeout := heartbeats.Load()
	if afterTimeout == 0 {
		t.Fatalf("expected at least 1 heartbeat before timeout, got 0")
	}
	time.Sleep(100 * time.Millisecond)
	if got := heartbeats.Load(); got != afterTimeout {
		t.Fatalf("heartbeats continued after step timeout: before=%d after=%d", afterTimeout, got)
	}

	close(releaseHandler)
	<-done
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInFlightHeartbeatStopsBeforeReport(t *testing.T) {
	c := NewTestClient("http://piton.test", "")
	c.heartbeatInterval = 5 * time.Millisecond

	heartbeatStarted := make(chan struct{})
	heartbeatFinished := make(chan struct{})
	var startedOnce, finishedOnce sync.Once
	reportSawHeartbeatFinished := false

	c.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/api/v1/workers/heartbeat":
			startedOnce.Do(func() { close(heartbeatStarted) })
			<-r.Context().Done()
			finishedOnce.Do(func() { close(heartbeatFinished) })
			return nil, r.Context().Err()
		case "/api/v1/workers/report":
			select {
			case <-heartbeatFinished:
				reportSawHeartbeatFinished = true
			default:
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"code":0,"message":"ok","ttl":1,"data":{"status":"running"}}`)),
			}, nil
		default:
			return nil, io.ErrUnexpectedEOF
		}
	})}

	c.workflows["t"] = map[string]ActivityFunc{
		"step": func(context.Context, *StepContext) (any, error) {
			<-heartbeatStarted
			return "done", nil
		},
	}

	c.executeTask(context.Background(), &polledTask{
		WorkflowID:   "wf-1",
		WorkflowType: "t",
		ClaimToken:   "tok-1",
		StepIndex:    0,
		StepName:     "step",
		TimeoutMS:    5000,
	})

	if !reportSawHeartbeatFinished {
		t.Fatal("report started before the in-flight heartbeat was canceled and finished")
	}
}

func TestSetLoggerAndPayloadCodecAreConcurrencySafe(t *testing.T) {
	c := NewTestClient("http://piton.test", "")
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				c.SetLogger(slog.Default())
				c.SetPayloadCodec(nil)
				_ = c.log()
				_ = c.payloadCodec()
				_, _ = c.encodeValue(map[string]any{"k": "v"})
			}
		}()
	}
	wg.Wait()
}
