package sdk_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	sdk "github.com/pitonflow/piton-go"
)

func TestAESGCMCodecRoundTripAndKeyRotation(t *testing.T) {
	keyV1 := bytes.Repeat([]byte{0x11}, 32)
	keyV2 := bytes.Repeat([]byte{0x22}, 32)

	codecV1, err := sdk.NewAESGCMCodec("v1", keyV1, nil)
	if err != nil {
		t.Fatalf("NewAESGCMCodec v1: %v", err)
	}

	orig := map[string]any{"secret": "ssn-123-45", "amount": float64(99)}
	enc, err := codecV1.Encode(orig)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !sdk.IsEncryptedEnvelope(enc) {
		t.Fatalf("expected encrypted envelope, got %T %v", enc, enc)
	}

	// Ensure plaintext secret never appears in serialized ciphertext.
	raw, _ := json.Marshal(enc)
	if bytes.Contains(raw, []byte("ssn-123-45")) {
		t.Fatalf("plaintext leaked into encrypted envelope: %s", string(raw))
	}

	// Rotate to v2 while retaining v1 in keyring for decryption.
	codecV2, err := sdk.NewAESGCMCodec("v2", keyV2, map[string][]byte{"v1": keyV1})
	if err != nil {
		t.Fatalf("NewAESGCMCodec v2: %v", err)
	}

	dec, err := codecV2.Decode(enc)
	if err != nil {
		t.Fatalf("Decode with rotated keyring: %v", err)
	}
	decMap, ok := dec.(map[string]any)
	if !ok || decMap["secret"] != "ssn-123-45" {
		t.Fatalf("unexpected decoded value: %#v", dec)
	}

	// Unencrypted payloads pass through untouched.
	plain := map[string]any{"plain": true}
	pass, err := codecV2.Decode(plain)
	if err != nil || pass.(map[string]any)["plain"] != true {
		t.Fatalf("expected plaintext pass-through, got %#v (%v)", pass, err)
	}
}

func TestClientE2EEncryptsAndDecryptsPayloads(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	codec, err := sdk.NewAESGCMCodec("k1", key, nil)
	if err != nil {
		t.Fatalf("NewAESGCMCodec: %v", err)
	}

	var (
		mu             sync.Mutex
		storedInput    map[string]any
		storedReport   map[string]any
		pollCount      int
		seenStepInput  map[string]any
		seenStepOutput map[string]any
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		switch r.URL.Path {
		case "/api/v1/workflows":
			writeOK(w, json.RawMessage(`{"type":"secret_flow"}`))
		case "/api/v1/runs":
			mu.Lock()
			storedInput, _ = body["input"].(map[string]any)
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"run_id":"wf-enc-1","activated":true}`))
		case "/api/v1/runs/wf-enc-1":
			mu.Lock()
			in := storedInput
			repOut := storedReport["output"]
			mu.Unlock()
			writeOK(w, map[string]any{
				"run": map[string]any{
					"run_id": "wf-enc-1",
					"status": "completed",
					"input":  in,
					"output": map[string]any{"step1": repOut},
				},
			})
		case "/api/v1/workers/poll":
			mu.Lock()
			pollCount++
			n := pollCount
			in := storedInput
			mu.Unlock()
			if n == 1 {
				prevOut, _ := codec.Encode(map[string]any{"prior": "ok"})
				writeOK(w, map[string]any{
					"task": map[string]any{
						"run_id":       "wf-enc-1",
						"type":         "secret_flow",
						"workflow_key": "sec:1",
						"claim_token":  "tok-1",
						"step_index":   0,
						"step_name":    "step1",
						"attempt":      1,
						"timeout_ms":   5000,
						"input":        in,
						"output":       map[string]any{"prev": prevOut},
					},
				})
			} else {
				writeOK(w, json.RawMessage(`{"task":null}`))
			}
		case "/api/v1/workers/report":
			mu.Lock()
			storedReport = body
			mu.Unlock()
			writeOK(w, json.RawMessage(`{"ok":true}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client := sdk.NewTestClient(srv.URL, "ptn_e2e_key")
	client.SetPayloadCodec(codec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := client.RegisterWorkflow(ctx, sdk.Workflow{
		Type: "secret_flow",
		Steps: []sdk.Step{
			{
				Name:    "step1",
				Timeout: 5 * time.Second,
				Activity: func(_ context.Context, sc *sdk.StepContext) (any, error) {
					mu.Lock()
					seenStepInput = sc.Input
					seenStepOutput = sc.Output
					mu.Unlock()
					defer cancel()
					return map[string]any{"token": "top-secret-output"}, nil
				},
			},
		},
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if _, _, err := client.StartWorkflow(ctx, "secret_flow", "sec:1", map[string]any{"api_secret": "sk-live-999"}); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	_ = client.RunWorker(ctx, 1)

	mu.Lock()
	if !sdk.IsEncryptedEnvelope(storedInput) {
		t.Fatalf("server received unencrypted input: %#v", storedInput)
	}
	if !sdk.IsEncryptedEnvelope(storedReport["output"]) {
		t.Fatalf("server received unencrypted output: %#v", storedReport["output"])
	}
	if seenStepInput["api_secret"] != "sk-live-999" {
		t.Fatalf("worker did not decrypt input: %#v", seenStepInput)
	}
	prevMap, _ := seenStepOutput["prev"].(map[string]any)
	if prevMap["prior"] != "ok" {
		t.Fatalf("worker did not decrypt prior output: %#v", seenStepOutput)
	}
	mu.Unlock()

	// GetWorkflow should transparently decrypt input and output for the key holder.
	detail, err := client.GetWorkflow(context.Background(), "wf-enc-1")
	if err != nil {
		t.Fatalf("GetWorkflow: %v", err)
	}
	wf := detail["run"].(map[string]any)
	if wf["input"].(map[string]any)["api_secret"] != "sk-live-999" {
		t.Fatalf("GetWorkflow did not decrypt input: %#v", wf["input"])
	}
	step1Out := wf["output"].(map[string]any)["step1"].(map[string]any)
	if step1Out["token"] != "top-secret-output" {
		t.Fatalf("GetWorkflow did not decrypt output: %#v", step1Out)
	}
}
