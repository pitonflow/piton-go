package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	sdk "github.com/pitonflow/piton-go"
)

type order struct {
	OrderID string `json:"order_id" description:"Number on the receipt"`
	Express bool   `json:"express,omitempty"`
}

// Example external service connecting to a Piton server
// using only PITON_URL and PITON_API_KEY (no direct Postgres access needed).
//
// Usage:
//
//	PITON_URL=http://localhost:8080 PITON_API_KEY=ptn_... go run ./examples/remote-worker
func main() {
	baseURL := os.Getenv("PITON_URL")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	apiKey := os.Getenv("PITON_API_KEY")
	if apiKey == "" {
		fmt.Fprintln(os.Stderr, "PITON_API_KEY is required (create one in Piton Console -> API Keys)")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client := sdk.NewClientAt(baseURL, apiKey)

	if err := client.RegisterWorkflow(ctx, sdk.Workflow{
		Type:        "order_pipeline",
		Description: "Charge and ship an order",
		Steps: []sdk.Step{
			{
				Name:        "validate_order",
				Description: "Check that the order can be shipped",
				Timeout:     10 * time.Second,
				MaxRetry:    1,
				Activity: sdk.Typed(func(_ context.Context, in order, _ *sdk.StepContext) (any, error) {
					fmt.Printf("[go-worker] validating order %s express=%t\n", in.OrderID, in.Express)
					time.Sleep(300 * time.Millisecond)
					return map[string]any{"valid": true}, nil
				}),
			},
			{
				Name:      "process_payment",
				DependsOn: []string{"validate_order"},
				Timeout:   30 * time.Second,
				MaxRetry:  2,
				Activity: func(_ context.Context, sc *sdk.StepContext) (any, error) {
					fmt.Printf("[go-worker] charging payment workflow_key=%s\n", sc.WorkflowKey)
					time.Sleep(500 * time.Millisecond)
					return map[string]any{"paid": true, "tx": "tx_9981"}, nil
				},
			},
			{
				Name:      "notify_warehouse",
				DependsOn: []string{"process_payment"},
				Timeout:   10 * time.Second,
				Activity: func(_ context.Context, sc *sdk.StepContext) (any, error) {
					fmt.Printf("[go-worker] notifying warehouse workflow_key=%s\n", sc.WorkflowKey)
					return map[string]any{"dispatched": true}, nil
				},
			},
		},
	}); err != nil {
		fmt.Fprintf(os.Stderr, "register workflow failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("Registered order_pipeline! Trigger it from Piton Console or API.")
	_ = client.RunWorker(ctx, 4)
}
