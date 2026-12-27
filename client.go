package sdk

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

var sdkUserAgent = func() string {
	info, _ := debug.ReadBuildInfo()
	return "Piton-Go-SDK/" + sdkVersion(info)
}()

// Use the SDK dependency's version, never the host application's version or a local path.
func sdkVersion(info *debug.BuildInfo) string {
	const dev = "0.0.0-dev"
	if info == nil {
		return dev
	}
	path := reflect.TypeOf(Client{}).PkgPath()
	for _, dep := range info.Deps {
		if dep.Path != path {
			continue
		}
		if dep.Replace != nil {
			dep = dep.Replace
		}
		if strings.HasPrefix(dep.Version, "v") {
			return strings.TrimPrefix(dep.Version, "v")
		}
		break
	}
	return dev
}

// StepContext carries the read-only input, accumulated outputs, and optional
// checkpoint for a single remote step execution.
type StepContext struct {
	WorkflowID   string
	WorkflowType string
	WorkflowKey  string
	StepName     string
	Attempt      int
	Input        map[string]any
	Output       map[string]any
	Checkpoint   any
	// Resume is why the step's last wait ended, or nil if the step has not waited. It stays
	// the same when the step is retried, until the step waits again.
	Resume *Resume
}

// Reasons why a wait ended.
const (
	ResumeSignal = "signal" // the signal arrived
	ResumePoll   = "poll"   // the poll fallback passed before the signal arrived
	ResumeTimer  = "timer"  // the sleep is over
)

// Resume tells a step why its last wait ended.
type Resume struct {
	Kind     string `json:"kind"`
	SignalID string `json:"signal_id"`
	Payload  any    `json:"payload"` // what the sender attached to the signal, if anything
}

// DecodeCheckpoint decodes the step checkpoint into T via JSON round-trip.
func DecodeCheckpoint[T any](sc *StepContext) (T, bool) {
	if sc == nil {
		var zero T
		return zero, false
	}
	return decodeJSON[T](sc.Checkpoint)
}

// DecodeSignal decodes the payload of the signal that ended the step's last wait into T. ok is
// false if no signal did, or it had no payload that fits T.
func DecodeSignal[T any](sc *StepContext) (payload T, ok bool) {
	if sc == nil || sc.Resume == nil || sc.Resume.Kind != ResumeSignal {
		return payload, false
	}
	return decodeJSON[T](sc.Resume.Payload)
}

func decodeJSON[T any](value any) (T, bool) {
	var out T
	if value == nil {
		return out, false
	}
	b, err := json.Marshal(value)
	if err != nil || json.Unmarshal(b, &out) != nil {
		return out, false
	}
	return out, true
}

// ActivityFunc executes one step inside the remote application process.
type ActivityFunc func(ctx context.Context, sc *StepContext) (any, error)

// Directive allows an ActivityFunc to return durable control-flow instructions
// (Sleep, WaitForSignal, Yield) instead of completing the step.
type Directive struct {
	action         string
	checkpoint     any
	sleepMS        int64
	signalType     string
	waitKey        string
	generation     int64
	pollFallbackMS int64
}

// Sleep suspends the step for delay without holding a worker or consuming retries.
func Sleep(delay time.Duration, checkpoint any) *Directive {
	return &Directive{
		action:     "sleep",
		sleepMS:    delay.Milliseconds(),
		checkpoint: checkpoint,
	}
}

// WaitForSignal suspends the step until an external signal arrives.
func WaitForSignal(signalType, waitKey string, generation int64, checkpoint any) *Directive {
	if generation <= 0 {
		generation = 1
	}
	return &Directive{
		action:     "wait_signal",
		signalType: signalType,
		waitKey:    waitKey,
		generation: generation,
		checkpoint: checkpoint,
	}
}

// Yield checkpoints progress and immediately releases the claim for re-entry.
func Yield(checkpoint any) *Directive {
	return &Directive{
		action:     "yield",
		checkpoint: checkpoint,
	}
}

type nonRetryableError struct{ err error }

func (e nonRetryableError) Error() string { return e.err.Error() }
func (e nonRetryableError) Unwrap() error { return e.err }

// NonRetryable wraps an error so Piton skips remaining MaxRetry attempts.
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return nonRetryableError{err: err}
}

// Step defines one node in a remote workflow DAG.
type Step struct {
	Name      string
	DependsOn []string
	Timeout   time.Duration
	MaxRetry  int
	OnFailed  string // "stop" (default) or "skip"
	// Activity is an ActivityFunc, or a function with a typed input wrapped in Typed.
	Activity any
	// Description says what the step does. The console shows it.
	Description string
}

// Workflow defines a remote workflow registered with Piton Control Plane.
type Workflow struct {
	Type    string
	Version string // optional immutable version key; defaults to the computed DAG fingerprint
	Promote *bool  // optional: whether to move the "default" alias to this version
	Steps   []Step
	// Description says what the workflow is for. The console shows it.
	Description string
}

// Client connects an external application to https://pitonflow.com
// using a workspace-bound Bearer API key (zero database dependency).
type Client struct {
	*clientEndpoint
	workerID          string
	httpClient        *http.Client
	heartbeatInterval time.Duration
	logger            *slog.Logger
	codec             PayloadCodec

	mu        sync.RWMutex
	workflows map[string]map[string]ActivityFunc
	versions  map[string]string
	inputs    map[string]reflect.Type // of the workflows with typed steps
}

// Store credentials behind a pointer so formatting a dereferenced Client or
// an unexported field cannot expand the key when fmt bypasses String.
type clientEndpoint struct {
	baseURL string
	apiKey  string
}

// String omits credentials, the endpoint and worker state.
func (*Client) String() string { return "piton.Client{redacted}" }

// GoString keeps %#v from expanding private fields.
func (c *Client) GoString() string { return c.String() }

// LogValue gives text and JSON slog handlers the same safe representation.
func (c *Client) LogValue() slog.Value { return slog.StringValue(c.String()) }

// NewClient connects to the hosted Piton service using a workspace API key.
func NewClient(apiKey string) *Client {
	var rnd [16]byte
	_, _ = rand.Read(rnd[:])
	return &Client{
		clientEndpoint: &clientEndpoint{
			baseURL: "https://pitonflow.com",
			apiKey:  strings.TrimSpace(apiKey),
		},
		workerID: "go-" + hex.EncodeToString(rnd[:]),
		httpClient: &http.Client{
			Timeout: 35 * time.Second,
			// Never forward a workspace key or replay a workflow body at a redirect target.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		heartbeatInterval: 20 * time.Second,
		logger:            slog.Default(),
		workflows:         make(map[string]map[string]ActivityFunc),
		versions:          make(map[string]string),
		inputs:            make(map[string]reflect.Type),
	}
}

// SetLogger configures structured logging for the remote worker.
func (c *Client) SetLogger(logger *slog.Logger) {
	if logger == nil {
		return
	}
	c.mu.Lock()
	c.logger = logger
	c.mu.Unlock()
}

// SetPayloadCodec configures an optional client-side end-to-end encryption codec
// for workflow inputs, step outputs, checkpoints, and signal payloads.
func (c *Client) SetPayloadCodec(codec PayloadCodec) {
	c.mu.Lock()
	c.codec = codec
	c.mu.Unlock()
}

func (c *Client) log() *slog.Logger {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.logger
}

var logRequestID = regexp.MustCompile(`^req_[A-Za-z0-9]{1,64}$`)

// Keep raw errors, URLs and response bodies out of automatic worker logs.
// Callers still receive the original error for their own diagnostics.
func workerLogFields(err error) []any {
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr == nil {
		return nil
	}
	fields := []any{"status", apiErr.Status}
	if apiErr.Code != 0 {
		fields = append(fields, "code", int(apiErr.Code))
	}
	if logRequestID.MatchString(apiErr.RequestID) {
		fields = append(fields, "request_id", apiErr.RequestID)
	}
	return fields
}

func (c *Client) payloadCodec() PayloadCodec {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.codec
}

// RegisterWorkflow registers the workflow DAG plan with Piton Control Plane
// and binds local Go Activity functions for worker execution. The steps wrapped in Typed say
// which input the workflow takes, and Piton refuses to start a run whose input does not fit.
func (c *Client) RegisterWorkflow(ctx context.Context, wf Workflow) error {
	if wf.Type == "" || len(wf.Steps) == 0 {
		return errors.New("piton/sdk: workflow type and steps are required")
	}
	if err := checkDefinition(wf); err != nil {
		return err
	}
	type stepSpec struct {
		Name      string   `json:"name"`
		DependsOn []string `json:"depends_on,omitempty"`
		TimeoutMS int64    `json:"timeout_ms,omitempty"`
		MaxRetry  int      `json:"max_retry,omitempty"`
		OnFailed  string   `json:"on_failed,omitempty"`

		Description string `json:"description,omitempty"`
	}
	specs := make([]stepSpec, len(wf.Steps))
	handlers := make(map[string]ActivityFunc, len(wf.Steps))
	var input reflect.Type
	var inputStep string
	for i, s := range wf.Steps {
		activity, in, err := asActivity(s.Activity)
		if err != nil {
			return fmt.Errorf("piton/sdk: step %q: %w", s.Name, err)
		}
		if in != nil && input != nil && in != input {
			return fmt.Errorf("piton/sdk: all steps of %q get the same input, but step %q takes %s and step %q takes %s",
				wf.Type, inputStep, input, s.Name, in)
		}
		if in != nil && input == nil {
			input, inputStep = in, s.Name
		}
		timeoutMS := s.Timeout.Milliseconds()
		if timeoutMS <= 0 {
			timeoutMS = 30_000
		}
		specs[i] = stepSpec{
			Name:      s.Name,
			DependsOn: s.DependsOn,
			TimeoutMS: timeoutMS,
			MaxRetry:  s.MaxRetry,
			OnFailed:  s.OnFailed,

			Description: s.Description,
		}
		handlers[s.Name] = activity
	}

	body := map[string]any{"type": wf.Type, "steps": specs}
	if wf.Version != "" {
		body["version"] = wf.Version
	}
	if wf.Promote != nil {
		body["promote"] = *wf.Promote
	}
	if wf.Description != "" {
		body["description"] = wf.Description
	}
	if input != nil {
		schema, err := inputSchema(input)
		if err != nil {
			return fmt.Errorf("piton/sdk: step %q: %w", inputStep, err)
		}
		body["input_schema"] = schema
	}
	var regResp struct {
		Version string `json:"version"`
	}
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/workflows", body, &regResp); err != nil {
		return err
	}
	version := regResp.Version
	if version == "" {
		version = wf.Version
	}

	c.mu.Lock()
	c.workflows[wf.Type] = handlers
	c.versions[wf.Type] = version
	c.inputs[wf.Type] = input
	c.mu.Unlock()
	return nil
}

// SetAlias points a mutable alias (such as "default" or "canary") of wfType to an existing version.
func (c *Client) SetAlias(ctx context.Context, wfType, alias, version string) error {
	if err := checkTarget(wfType, version, alias); err != nil {
		return err
	}
	return c.doJSON(ctx, http.MethodPut, fmt.Sprintf("/api/v1/workflows/%s/aliases/%s", url.PathEscape(wfType), url.PathEscape(alias)), map[string]any{
		"version": version,
	}, nil)
}

// Priority is the scheduling priority of a workflow run.
// Higher-priority runs are claimed before lower-priority ones:
// urgent > high > normal > low > background.
type Priority string

const (
	PriorityUrgent     Priority = "urgent"
	PriorityHigh       Priority = "high"
	PriorityNormal     Priority = "normal"
	PriorityLow        Priority = "low"
	PriorityBackground Priority = "background"
)

// StartOption configures a workflow run started with StartWorkflow.
type StartOption func(*startOptions)

type startOptions struct {
	priority Priority
	version  string
	alias    string
}

// WithPriority sets the scheduling priority for the workflow run.
func WithPriority(p Priority) StartOption {
	return func(o *startOptions) {
		o.priority = p
	}
}

// WithVersion pins the started workflow run to a specific immutable definition version.
func WithVersion(version string) StartOption {
	return func(o *startOptions) {
		o.version = version
	}
}

// WithAlias resolves the started workflow run through a mutable definition alias (e.g. "canary").
func WithAlias(alias string) StartOption {
	return func(o *startOptions) {
		o.alias = alias
	}
}

// StartWorkflow starts or resumes a workflow run on Piton Control Plane. input is a
// map[string]any, a struct or nil. If c registered the workflow with a typed step, an input
// that does not fit fails with an InputError before anything is sent.
func (c *Client) StartWorkflow(ctx context.Context, wfType, workflowKey string, input any, opts ...StartOption) (string, bool, error) {
	if err := checkText("workflow_key", workflowKey, MaxWorkflowKey); err != nil {
		return "", false, err
	}
	var cfg startOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := checkTarget(wfType, cfg.version, cfg.alias); err != nil {
		return "", false, err
	}
	object, err := toObject(input)
	if err != nil {
		return "", false, err
	}
	c.mu.RLock()
	declared := c.inputs[wfType]
	c.mu.RUnlock()
	if declared != nil {
		if err := checkInput(declared, object); err != nil {
			return "", false, err
		}
	}
	var wireInput any = object
	if codec := c.payloadCodec(); codec != nil && object != nil {
		encoded, err := codec.Encode(object)
		if err != nil {
			return "", false, err
		}
		wireInput = encoded
	}
	payload := map[string]any{
		"type":         wfType,
		"workflow_key": workflowKey,
		"input":        wireInput,
	}
	if cfg.priority != "" {
		payload["priority"] = string(cfg.priority)
	}
	if cfg.version != "" {
		payload["version"] = cfg.version
	}
	if cfg.alias != "" {
		payload["alias"] = cfg.alias
	}
	var resp struct {
		ID        string `json:"run_id"`
		Activated bool   `json:"activated"`
	}
	err = c.doJSON(ctx, http.MethodPost, "/api/v1/runs", payload, &resp)
	return resp.ID, resp.Activated, err
}

// GetWorkflow fetches a workflow run's current state and attempt history.
// When a PayloadCodec is configured, encrypted input, step outputs, and step
// checkpoints are transparently decoded.
func (c *Client) GetWorkflow(ctx context.Context, workflowID string) (map[string]any, error) {
	var resp map[string]any
	if err := c.doJSON(ctx, http.MethodGet, "/api/v1/runs/"+url.PathEscape(workflowID), nil, &resp); err != nil {
		return nil, err
	}
	if err := c.decodeWorkflowDetail(resp); err != nil {
		return nil, err
	}
	return resp, nil
}

// SignalOption adds to a signal sent with DeliverSignal.
type SignalOption func(*signalOptions)

type signalOptions struct {
	id      string
	payload any
}

// WithSignalID makes redelivery of the same external event idempotent.
// Use a fresh ID for a new event and reuse the ID when retrying a delivery.
func WithSignalID(id string) SignalOption {
	return func(o *signalOptions) { o.id = id }
}

// WithSignalPayload attaches a JSON value to a signal, such as who approved and why. The
// waiting step reads it with DecodeSignal.
func WithSignalPayload(payload any) SignalOption {
	return func(o *signalOptions) { o.payload = payload }
}

// DeliverSignal sends a signal to wake a waiting workflow.
func (c *Client) DeliverSignal(ctx context.Context, workflowID, signalType, waitKey string, generation int64, options ...SignalOption) (bool, error) {
	var opts signalOptions
	for _, option := range options {
		option(&opts)
	}
	if err := checkSignal(signalType, waitKey, opts.id); err != nil {
		return false, err
	}
	body := map[string]any{
		"signal_type": signalType,
		"wait_key":    waitKey,
		"generation":  generation,
	}
	if opts.id != "" {
		body["signal_id"] = opts.id
	}
	if opts.payload != nil {
		payload, err := c.encodeValue(opts.payload)
		if err != nil {
			return false, err
		}
		body["payload"] = payload
	}
	var resp struct {
		Activated bool `json:"activated"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/runs/"+url.PathEscape(workflowID)+"/signal", body, &resp)
	return resp.Activated, err
}

// ReplayWorkflow replays failed steps of a failed workflow run.
func (c *Client) ReplayWorkflow(ctx context.Context, workflowID string) (bool, error) {
	var resp struct {
		Activated bool `json:"activated"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/runs/"+url.PathEscape(workflowID)+"/replay", nil, &resp)
	return resp.Activated, err
}

// CancelWorkflow requests cancellation of an active workflow run.
func (c *Client) CancelWorkflow(ctx context.Context, workflowID string) (bool, string, error) {
	var resp struct {
		Canceled bool   `json:"canceled"`
		Status   string `json:"status"`
	}
	err := c.doJSON(ctx, http.MethodPost, "/api/v1/runs/"+url.PathEscape(workflowID)+"/cancel", nil, &resp)
	return resp.Canceled, resp.Status, err
}

// RunWorker starts concurrency long-polling worker loops until ctx is canceled.
func (c *Client) RunWorker(ctx context.Context, concurrency int) error {
	if concurrency <= 0 {
		concurrency = 4
	}
	c.mu.RLock()
	wfTypes := make([]string, 0, len(c.workflows))
	pollDefs := make([]map[string]any, 0, len(c.workflows))
	for t := range c.workflows {
		wfTypes = append(wfTypes, t)
		item := map[string]any{"type": t}
		if v := c.versions[t]; v != "" {
			item["version"] = v
		}
		pollDefs = append(pollDefs, item)
	}
	c.mu.RUnlock()
	if len(wfTypes) > MaxWorkflowTypes || len(pollDefs) > MaxDefinitions {
		return fmt.Errorf("piton: worker exceeds poll limit of %d definitions", min(MaxWorkflowTypes, MaxDefinitions))
	}
	if len(wfTypes) == 0 {
		return errors.New("piton/sdk: no workflows registered")
	}

	c.log().Info("worker_started", "concurrency", concurrency)
	var wg sync.WaitGroup
	for i := range concurrency {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			c.pollLoop(ctx, workerID, wfTypes, pollDefs)
		}(i + 1)
	}
	wg.Wait()
	return ctx.Err()
}

type polledTask struct {
	WorkflowID        string         `json:"run_id"`
	WorkflowType      string         `json:"type"`
	WorkflowKey       string         `json:"workflow_key"`
	DefinitionVersion string         `json:"definition_version,omitempty"`
	ClaimToken        string         `json:"claim_token"`
	StepIndex         int            `json:"step_index"`
	StepName          string         `json:"step_name"`
	Attempt           int            `json:"attempt"`
	TimeoutMS         int64          `json:"timeout_ms"`
	Input             map[string]any `json:"input"`
	Output            map[string]any `json:"output"`
	Checkpoint        any            `json:"checkpoint"`
	Resume            *Resume        `json:"resume"`
}

func (c *Client) pollLoop(ctx context.Context, workerID int, wfTypes []string, pollDefs []map[string]any) {
	for {
		if ctx.Err() != nil {
			return
		}
		var resp struct {
			Task *polledTask `json:"task"`
		}
		body := map[string]any{
			"workflow_types": wfTypes,
			"definitions":    pollDefs,
			"lease_ms":       60_000,
			"wait_ms":        15_000,
			"worker_id":      c.workerID,
			"sdk":            "go",
		}
		err := c.doJSON(ctx, http.MethodPost, "/api/v1/workers/poll", body, &resp)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.log().Warn("poll_failed", append(workerLogFields(err), "worker", workerID)...)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if resp.Task == nil {
			continue
		}
		c.executeTask(ctx, resp.Task)
	}
}

// executeTask runs a step and reports what became of it. The report is sent even if ctx ends,
// so that finished work is not lost when the worker stops.
func (c *Client) executeTask(ctx context.Context, task *polledTask) {
	if checkText("claim_token", task.ClaimToken, MaxClaimToken) != nil {
		c.log().Error("invalid_claim_token_length")
		return
	}
	timeout := time.Duration(task.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	stepCtx, cancelStep := context.WithTimeout(ctx, timeout)
	defer cancelStep()

	stopRenewing := c.renewLease(stepCtx, task)
	started := time.Now()
	report := c.runStep(stepCtx, task)
	stopRenewing()
	cancelStep()

	report["run_id"] = task.WorkflowID
	report["claim_token"] = task.ClaimToken
	report["step_index"] = task.StepIndex
	report["elapsed_ms"] = time.Since(started).Milliseconds()
	_ = c.report(context.WithoutCancel(ctx), report)
}

// renewLease keeps the claim of the task until the returned function is called or stepCtx ends
// (step timeout or worker shutdown), so a stuck handler can never renew its lease forever.
func (c *Client) renewLease(stepCtx context.Context, task *polledTask) (stop func()) {
	interval := c.heartbeatInterval
	if interval <= 0 {
		interval = 20 * time.Second
	}
	heartbeatCtx, cancel := context.WithCancel(stepCtx)
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				if heartbeatCtx.Err() != nil {
					return
				}
				var resp struct {
					Renewed *bool `json:"renewed"`
				}
				err := c.doJSON(heartbeatCtx, http.MethodPost, "/api/v1/workers/heartbeat", map[string]any{
					"run_id":      task.WorkflowID,
					"claim_token": task.ClaimToken,
					"lease_ms":    60_000,
				}, &resp)
				if err == nil && resp.Renewed != nil && !*resp.Renewed {
					return
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			cancel()
			<-stopped
		})
	}
}

// runStep calls the handler of the step and returns the action to report. A panic in the
// handler or the codec fails the step like an error, instead of ending the whole worker.
func (c *Client) runStep(ctx context.Context, task *polledTask) (action map[string]any) {
	c.mu.RLock()
	handler := c.workflows[task.WorkflowType][task.StepName]
	c.mu.RUnlock()
	defer func() {
		if p := recover(); p != nil {
			c.log().Error("step_panicked")
			action = failedReport(false)
		}
	}()

	if handler == nil {
		return failedReport(false)
	}

	input, output, checkpoint, err := c.decodeTaskPayloads(task)
	if err != nil {
		return failedReport(true)
	}
	if err := c.decodeResume(task.Resume); err != nil {
		return failedReport(true)
	}

	result, err := handler(ctx, &StepContext{
		WorkflowID:   task.WorkflowID,
		WorkflowType: task.WorkflowType,
		WorkflowKey:  task.WorkflowKey,
		StepName:     task.StepName,
		Attempt:      task.Attempt,
		Input:        input,
		Output:       output,
		Checkpoint:   checkpoint,
		Resume:       task.Resume,
	})
	if err != nil {
		var nr nonRetryableError
		return failedReport(errors.As(err, &nr))
	}

	if dir, ok := result.(*Directive); ok && dir != nil {
		if dir.sleepMS < 0 || dir.sleepMS > MaxSleepMS || dir.pollFallbackMS < 0 || dir.pollFallbackMS > MaxPollFallbackMS || checkSignal(dir.signalType, dir.waitKey, "") != nil {
			return failedReport(true)
		}
		wireCheckpoint, err := c.encodeValue(dir.checkpoint)
		if err != nil {
			return failedReport(true)
		}
		return map[string]any{
			"action":           dir.action,
			"checkpoint":       wireCheckpoint,
			"sleep_ms":         dir.sleepMS,
			"signal_type":      dir.signalType,
			"wait_key":         dir.waitKey,
			"generation":       dir.generation,
			"poll_fallback_ms": dir.pollFallbackMS,
		}
	}
	wireOutput, err := c.encodeValue(result)
	if err != nil {
		return failedReport(true)
	}
	return map[string]any{"action": "complete", "output": wireOutput}
}

func failedReport(nonRetryable bool) map[string]any {
	return map[string]any{"action": "fail", "non_retryable": nonRetryable}
}

func (c *Client) encodeValue(val any) (any, error) {
	codec := c.payloadCodec()
	if codec == nil || val == nil {
		return val, nil
	}
	return codec.Encode(val)
}

func (c *Client) decodeTaskPayloads(task *polledTask) (map[string]any, map[string]any, any, error) {
	codec := c.payloadCodec()
	if codec == nil {
		return task.Input, task.Output, task.Checkpoint, nil
	}
	input := task.Input
	if input != nil {
		dec, err := codec.Decode(input)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("decode task input: %w", err)
		}
		if m, ok := dec.(map[string]any); ok {
			input = m
		}
	}
	var output map[string]any
	if task.Output != nil {
		output = make(map[string]any, len(task.Output))
		for k, v := range task.Output {
			dec, err := codec.Decode(v)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("decode task output[%s]: %w", k, err)
			}
			output[k] = dec
		}
	}
	checkpoint := task.Checkpoint
	if checkpoint != nil {
		dec, err := codec.Decode(checkpoint)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("decode task checkpoint: %w", err)
		}
		checkpoint = dec
	}
	return input, output, checkpoint, nil
}

func (c *Client) decodeResume(resume *Resume) error {
	codec := c.payloadCodec()
	if codec == nil || resume == nil || resume.Payload == nil {
		return nil
	}
	payload, err := codec.Decode(resume.Payload)
	if err != nil {
		return fmt.Errorf("decode signal payload: %w", err)
	}
	resume.Payload = payload
	return nil
}

func (c *Client) decodeWorkflowDetail(detail map[string]any) error {
	codec := c.payloadCodec()
	if codec == nil {
		return nil
	}
	wf, ok := detail["run"].(map[string]any)
	if !ok {
		return nil
	}
	if in, exists := wf["input"]; exists && in != nil {
		dec, err := codec.Decode(in)
		if err != nil {
			return err
		}
		wf["input"] = dec
	}
	if outMap, ok := wf["output"].(map[string]any); ok {
		for k, v := range outMap {
			dec, err := codec.Decode(v)
			if err != nil {
				return err
			}
			outMap[k] = dec
		}
	}
	if steps, ok := wf["steps"].([]any); ok {
		for _, item := range steps {
			if st, ok := item.(map[string]any); ok {
				if cp, exists := st["checkpoint"]; exists && cp != nil {
					dec, err := codec.Decode(cp)
					if err != nil {
						return err
					}
					st["checkpoint"] = dec
				}
				if resume, ok := st["resume"].(map[string]any); ok && resume["payload"] != nil {
					dec, err := codec.Decode(resume["payload"])
					if err != nil {
						return err
					}
					resume["payload"] = dec
				}
			}
		}
	}
	return nil
}

func (c *Client) report(ctx context.Context, payload map[string]any) error {
	if err := c.doJSON(ctx, http.MethodPost, "/api/v1/workers/report", payload, nil); err != nil {
		c.log().Error("report_failed", workerLogFields(err)...)
		return err
	}
	return nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", sdkUserAgent)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	res, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode >= 300 && res.StatusCode < 400 {
		return &APIError{Method: method, Path: path, Status: res.StatusCode, Body: "redirect refused; configure the final Piton URL"}
	}

	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	data, err := parseResponse(method, path, res.StatusCode, raw)
	if err != nil {
		return err
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}
