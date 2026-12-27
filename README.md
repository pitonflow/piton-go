# Piton Go SDK

Run durable workflows from Go 1.24+ using a workspace API key. The client uses the
Go standard library. Tests also use testify.

## Install

With access to the private repository, configure Git to authenticate with GitHub.
Include `github.com/pitonflow/*` in `GOPRIVATE` to bypass public module proxies.
In your application's Go module, run:

```sh
GOPRIVATE=github.com/pitonflow/* go get github.com/pitonflow/piton-go@main
```

Go records the resolved version in go.mod. No server checkout or database is needed.

## Run a worker

Create a key with the `workflow` scope in a test workspace and export it as
`PITON_API_KEY`. Save this as main.go and run `go run .`. The first call schedules
a timer. The next call reads the saved checkpoint. Stop the worker with Ctrl+C.

```go
package main

import (
    "context"
    "log"
    "os"
    "time"

    sdk "github.com/pitonflow/piton-go"
)

func main() {
    ctx := context.Background()
    key := os.Getenv("PITON_API_KEY")
    if key == "" {
        log.Fatal("set PITON_API_KEY")
    }
    client := sdk.NewClient(key)
    step := sdk.Step{Name: "fetch", MaxRetry: 1,
        Activity: func(_ context.Context, sc *sdk.StepContext) (any, error) {
            if sc.Checkpoint == nil {
                return sdk.Sleep(time.Second, map[string]any{"page": 1}), nil
            }
            return sc.Checkpoint, nil
        },
    }
    if err := client.RegisterWorkflow(ctx, sdk.Workflow{
        Type: "page_demo", Steps: []sdk.Step{step},
    }); err != nil {
        log.Fatal(err)
    }
    id, _, err := client.StartWorkflow(ctx, "page_demo", "page:1", map[string]any{})
    if err != nil {
        log.Fatal(err)
    }
    log.Println(id)
    log.Fatal(client.RunWorker(ctx, 1))
}
```

`NewClient` connects only to https://pitonflow.com. Use a new workflow key for a new run.
A retry starts the activity again, so use a stable idempotency key for external writes.
Pass `sdk.WithSignalID(eventID)` to `DeliverSignal` to deduplicate repeated deliveries.
See the [guides](https://pitonflow.com/docs) for signals, retries and error codes.

## Registration metadata

Typed inputs publish field names, types and validation rules. Only explicit
descriptions (including `description` struct tags) are shared. Code comments
and `default` tags are not included. Run inputs are serialized separately.

## Workflow keys

The `workflow_key` allows internal spaces but no leading or trailing spaces. Invalid or oversized keys are rejected before sending a request. Never truncate a key to fit. Use a short, stable ID such as `order:12345`.

## Worker privacy

Printing the client with `fmt` or logging it with `slog` shows only
`piton.Client{redacted}`. This does not protect separate variables containing
the API key or tools that inspect internal fields directly.

Automatic worker logs omit service URLs, workflow names, raw errors and response
bodies. Failure logs include HTTP status, API code and a validated request ID when
available. The default API error text uses the same summary. The error object
retains the response body, message and data for explicit inspection. Avoid logging
these fields or dumping the entire object.

Each client generates a random worker ID and reuses it across polls. The SDK
does not read or send the machine hostname. A new client gets a new ID.

Workers never include exception messages, categories or stack traces in failure
reports. Piton uses `action: fail` and `non_retryable` to apply your retry policy.
Log diagnostics locally with the run ID, step name and attempt. Keep sensitive
details out of workflow inputs, outputs and checkpoints, which are sent separately.

This SDK sends `action` to `/api/v1/workers/report`.

## Workflow request limits

String lengths count Unicode code points before trimming. Dependency names follow the step name limit. Poll targets follow the workflow type limit. Never truncate identifiers.

<!-- limits -->

| Field | Maximum | Unit |
|---|---:|---|
| `type` | 128 | Unicode code points |
| `workflow_key` | 256 | Unicode code points |
| `name` | 128 | Unicode code points |
| `description` | 2000 | Unicode code points |
| `version` | 128 | Unicode code points |
| `alias` | 64 | Unicode code points |
| `signal_type` | 128 | Unicode code points |
| `wait_key` | 256 | Unicode code points |
| `signal_id` | 256 | Unicode code points |
| `claim_token` | 256 | Unicode code points |
| `worker_id` | 128 | Unicode code points |
| `hostname` | 128 | Unicode code points |
| `sdk` | 64 | Unicode code points |
| `search` | 256 | Unicode code points |
| `status` | 32 | Unicode code points |
| `on_failed` | 32 | Unicode code points |
| `steps` | 256 | count |
| `depends_on` | 64 | count |
| `definitions` | 256 | count |
| `workflow_types` | 256 | count |
| `limit` | 200 | count |
| `max_retry` | 100 | count |
| `lease_ms` | 300000 | ms |
| `wait_ms` | 25000 | ms |
| `timeout_ms` | 86400000 | ms |
| `sleep_ms` | 31536000000 | ms |
| `poll_fallback_ms` | 31536000000 | ms |
| `retry_base_ms` | 31536000000 | ms |
| `retry_max_ms` | 31536000000 | ms |
| `elapsed_ms` | 31536000000 | ms |

Workflow types and step names allow multilingual text, internal spaces and punctuation except angle brackets. Versions allow `[A-Za-z0-9_.+-]`, aliases allow `[A-Za-z0-9_.-]`. `workflow_key`, `signal_id` and `wait_key` accept visible characters and internal spaces, e.g. `order/2026/12345`. Do not pad names or keys with spaces. Metadata rejects control, zero-width and bidi formatting characters. Descriptions allow LF and CRLF. JSON payloads retain their content.

<!-- end limits -->
