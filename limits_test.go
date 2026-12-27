package sdk

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestLocalLimits(t *testing.T) {
	c := NewTestClient("://invalid", "")
	long := strings.Repeat("🐸", 257)
	_, _, startErr := c.StartWorkflow(t.Context(), "order", "ok", nil, WithAlias(long))
	_, signalErr := c.DeliverSignal(t.Context(), "id", "ok", long, 1)
	for _, err := range []error{startErr, signalErr, c.SetAlias(t.Context(), "order", "ok", long), c.RegisterWorkflow(t.Context(), Workflow{Type: "order", Steps: []Step{{Name: "a", MaxRetry: 101}}})} {
		if err == nil || !strings.Contains(err.Error(), "limit") {
			t.Errorf("expected local limit error: %v", err)
		}
	}
	for _, directive := range []*Directive{Sleep(366*24*time.Hour, nil), WaitForSignal("s", long, 1, nil)} {
		c.workflows["order"] = map[string]ActivityFunc{"a": func(context.Context, *StepContext) (any, error) { return directive, nil }}
		report := c.runStep(t.Context(), &polledTask{WorkflowType: "order", StepName: "a"})
		if report["action"] != "fail" || report["non_retryable"] != true {
			t.Fatal("invalid directive must not be sent")
		}
	}
}

func TestMetadataCharacters(t *testing.T) {
	for _, value := range []string{" padded", "a ", "x\r", "x\x00", "x\u200b", "x\u202e", "x\U000e0100", "x\xff"} {
		if checkText("workflow_key", value, MaxWorkflowKey) == nil || checkSignal("ok", value, "") == nil {
			t.Errorf("accepted %q", value)
		}
	}
	if checkDefinition(Workflow{Type: "order", Steps: []Step{{Name: "ok", DependsOn: []string{"x\u200b"}}}}) == nil {
		t.Error("accepted invalid dependency")
	}
	if err := checkDefinition(Workflow{Type: "订单处理", Version: "v1.2.0+build.3", Steps: []Step{{Name: "生成 PDF"}}, Description: "a\r\nb\n<c>"}); err != nil {
		t.Fatal(err)
	}
}
