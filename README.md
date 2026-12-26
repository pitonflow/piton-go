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

Create a key with client and worker scopes in a test workspace and export it as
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

`NewClient` uses https://pitonflow.com. For self-hosting, use
`sdk.NewClientAt("http://localhost:8080", key)`. Use a new workflow key for a new run.
A retry starts the activity again, so use a stable idempotency key for external writes.
Pass `sdk.WithSignalID(eventID)` to `DeliverSignal` to deduplicate repeated deliveries.
See the [guides](https://pitonflow.com/docs) for signals, retries and error codes.
