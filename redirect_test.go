package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRejectRedirects(t *testing.T) {
	var hits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()
	for _, code := range []int{301, 302, 303, 307, 308} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/target" {
					hits.Add(1)
					return
				}
				location := target.URL + "/target"
				if r.Method == http.MethodGet {
					location = "/target"
				}
				w.Header().Set("Location", location+"?private-marker")
				w.WriteHeader(code)
				_, _ = w.Write([]byte("private-marker"))
			}))
			defer origin.Close()
			c := NewTestClient(origin.URL, "test-only")
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				var body any
				if method == http.MethodPost {
					body = map[string]string{"input": "test-only"}
				}
				err := c.doJSON(context.Background(), method, "/api/v1/runs", body, nil)
				var apiErr *APIError
				if !errors.As(err, &apiErr) || apiErr.Status != code || strings.Contains(err.Error(), "private-marker") {
					t.Errorf("%s: expected safe HTTP %d error, got %v", method, code, err)
				}
			}
		})
	}
	if hits.Load() != 0 {
		t.Fatalf("redirect target received %d requests", hits.Load())
	}
}
