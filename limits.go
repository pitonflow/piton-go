package sdk

import (
	"fmt"
	"time"
	"unicode/utf8"
)

func checkText(field, value string, maxLen int) error {
	if utf8.RuneCountInString(value) > maxLen {
		return fmt.Errorf("piton: %s exceeds limit of %d Unicode code points", field, maxLen)
	}
	if !validText(field, value) {
		return fmt.Errorf("piton: %s contains unsupported characters", field)
	}
	return nil
}

func checkTarget(name, version, alias string) error {
	if err := checkText("type", name, MaxWorkflowType); err != nil {
		return err
	}
	if err := checkText("version", version, MaxVersion); err != nil {
		return err
	}
	return checkText("alias", alias, MaxAlias)
}

func checkSignal(kind, key, id string) error {
	if err := checkText("signal_type", kind, MaxSignalType); err != nil {
		return err
	}
	if err := checkText("wait_key", key, MaxWaitKey); err != nil {
		return err
	}
	return checkText("signal_id", id, MaxSignalID)
}

func checkDefinition(w Workflow) error {
	if err := checkTarget(w.Type, w.Version, ""); err != nil {
		return err
	}
	if err := checkText("description", w.Description, MaxDescription); err != nil {
		return err
	}
	if len(w.Steps) > MaxSteps {
		return fmt.Errorf("piton: steps exceed limit of %d", MaxSteps)
	}
	for _, step := range w.Steps {
		if err := checkText("step.name", step.Name, MaxStepName); err != nil {
			return err
		}
		if err := checkText("step.description", step.Description, MaxDescription); err != nil {
			return err
		}
		if err := checkText("step.on_failed", step.OnFailed, MaxOnFailed); err != nil {
			return err
		}
		if len(step.DependsOn) > MaxDependsOn {
			return fmt.Errorf("piton: depends_on exceeds limit of %d", MaxDependsOn)
		}
		for _, dep := range step.DependsOn {
			if err := checkText("dependency name", dep, MaxStepName); err != nil {
				return err
			}
		}
		if step.MaxRetry < 0 || step.MaxRetry > MaxRetry {
			return fmt.Errorf("piton: max_retry outside limits 0..%d", MaxRetry)
		}
		if step.Timeout < 0 || step.Timeout > MaxTimeoutMS*time.Millisecond {
			return fmt.Errorf("piton: timeout_ms outside limits 0..%d", MaxTimeoutMS)
		}
	}
	return nil
}
