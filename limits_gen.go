// Code generated from model/limits.json. DO NOT EDIT.
package sdk

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

const (
	MaxWorkflowType   = 128
	MaxWorkflowKey    = 256
	MaxStepName       = 128
	MaxDescription    = 2000
	MaxVersion        = 128
	MaxAlias          = 64
	MaxSignalType     = 128
	MaxWaitKey        = 256
	MaxSignalID       = 256
	MaxClaimToken     = 256
	MaxWorkerID       = 128
	MaxHostname       = 128
	MaxSDK            = 64
	MaxSearch         = 256
	MaxStatus         = 32
	MaxOnFailed       = 32
	MaxSteps          = 256
	MaxDependsOn      = 64
	MaxDefinitions    = 256
	MaxWorkflowTypes  = 256
	MaxPageSize       = 200
	MaxRetry          = 100
	MaxLeaseMS        = 300000
	MaxWaitMS         = 25000
	MaxTimeoutMS      = 86400000
	MaxSleepMS        = 31536000000
	MaxPollFallbackMS = 31536000000
	MaxRetryBaseMS    = 31536000000
	MaxRetryMaxMS     = 31536000000
	MaxElapsedMS      = 31536000000
)

var invalidIdentifier = regexp.MustCompile(`[^A-Za-z0-9_.-]`)
var invalidVersion = regexp.MustCompile(`[^A-Za-z0-9_.+-]`)
var unsafeText = regexp.MustCompile(`[\x{0000}-\x{001F}\x{007F}-\x{00A0}\x{00AD}\x{034F}\x{0600}-\x{0605}\x{061C}\x{06DD}\x{070F}\x{0890}-\x{0891}\x{08E2}\x{115F}-\x{1160}\x{17B4}-\x{17B5}\x{180B}-\x{180F}\x{2000}-\x{200F}\x{2028}-\x{202F}\x{205F}-\x{206F}\x{2800}\x{3000}\x{3164}\x{FE00}-\x{FE0F}\x{FEFF}\x{FFA0}\x{FFF0}-\x{FFFB}\x{FFFD}\x{110BD}\x{110CD}\x{13430}-\x{1343F}\x{1BCA0}-\x{1BCA3}\x{1D173}-\x{1D17A}\x{E0000}-\x{E0FFF}]`)

// validText checks metadata only. Required fields and lengths are checked separately.
func validText(field, value string) bool {
	if !utf8.ValidString(value) {
		return false
	}
	switch field {
	case "description", "step.description":
		value = strings.ReplaceAll(strings.ReplaceAll(value, "\r\n", ""), "\n", "")
	case "alias", "step.on_failed", "status":
		return !invalidIdentifier.MatchString(value)
	case "version":
		return !invalidVersion.MatchString(value)
	case "type", "step.name", "dependency name":
		if strings.ContainsAny(value, "<>") {
			return false
		}
		fallthrough
	case "workflow_key", "wait_key", "signal_id":
		if strings.Trim(value, " ") != value {
			return false
		}
	default:
		if strings.ContainsAny(value, "<>") {
			return false
		}
	}
	return !unsafeText.MatchString(value)
}
