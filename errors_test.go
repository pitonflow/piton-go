package sdk_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	sdk "github.com/pitonflow/piton-go"
)

// writeOK answers like the server does on success.
func writeOK(w http.ResponseWriter, data any) {
	_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "message": "ok", "ttl": 1, "data": data})
}

func TestAPIError(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		want       sdk.APIError
		text       string
	}{
		{
			"known code", `{"code":15001,"request_id":"req_abc","reason":"run.not_found","message":"run not found: w","ttl":1,"data":{}}`, 200,
			sdk.APIError{Code: sdk.CodeRunNotFound, Message: "run not found: w"}, "piton api HTTP 200 code 15001 request_id req_abc",
		},
		{
			"fields", `{"code":10003,"request_id":"req_bad\nprivate","message":"validation failed","ttl":1,"data":{"errors":[{"field":"body.type","message":"required"}]}}`, 200,
			sdk.APIError{Code: sdk.CodeValidationFailed, Message: "validation failed; body.type: required"}, "piton api HTTP 200 code 10003",
		},
		{"proxy", "<html>bad gateway</html>", 502, sdk.APIError{}, "piton api HTTP 502"},
		{"not Piton", "<html>hello</html>", 200, sdk.APIError{}, "piton api HTTP 200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			_, err := sdk.NewTestClient(srv.URL, "").GetWorkflow(t.Context(), "w")
			var got *sdk.APIError
			if !errors.As(err, &got) {
				t.Fatalf("err = %v, want *APIError", err)
			}
			if got.Code == sdk.CodeRunNotFound && (!errors.Is(err, sdk.ErrRunNotFound) || errors.Is(err, sdk.ErrWorkflowNotFound) || got.Reason != "run.not_found" || got.RequestID != "req_abc" || string(got.Data) != "{}") {
				t.Fatalf("incorrect API error: %+v", *got)
			}
			if got.Status != tc.status || got.Code != tc.want.Code || got.Message != tc.want.Message {
				t.Errorf("got %+v", got)
			}
			if got.Body != tc.body || err.Error() != tc.text {
				t.Errorf("text = %q, want %q", err, tc.text)
			}
		})
	}
}
