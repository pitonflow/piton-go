package sdk

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestFailureReportOmitsBusinessError(t *testing.T) {
	c := NewClient("test")
	c.workflows["demo"] = map[string]ActivityFunc{"step": func(context.Context, *StepContext) (any, error) {
		return nil, errors.New("private detail")
	}}
	report := c.runStep(context.Background(), &polledTask{WorkflowType: "demo", StepName: "step"})
	if !reflect.DeepEqual(report, map[string]any{"action": "fail", "non_retryable": false}) {
		t.Fatalf("unexpected failure fields: %v", report)
	}
}
