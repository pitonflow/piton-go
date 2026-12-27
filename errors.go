package sdk

import (
	"encoding/json"
	"fmt"
	"strings"
)

// ErrorCode is a business identifier independent of HTTP status.
type ErrorCode int

// errorTarget lets callers use immutable constants with errors.Is.
type errorTarget ErrorCode

func (target errorTarget) Error() string { return ErrorCode(target).Reason() }

func (e *APIError) Is(target error) bool {
	code, ok := target.(errorTarget)
	return ok && e.Code != 0 && e.Code == ErrorCode(code)
}

// APIError is a request that the Piton server refused. Get it with errors.As.
type APIError struct {
	Method string
	Path   string
	// Status is the HTTP status. Piton sends 200 for refused requests too, so use Code.
	Status int
	// Code is 0 if the answer did not come from Piton, but from a proxy for instance.
	Code      ErrorCode
	Message   string
	Reason    string
	RequestID string
	Data      json.RawMessage
	// Body is the whole response.
	Body string
}

func (e *APIError) Error() string {
	text := fmt.Sprintf("piton api HTTP %d", e.Status)
	if e.Code != 0 {
		text += fmt.Sprintf(" code %d", e.Code)
	}
	if logRequestID.MatchString(e.RequestID) {
		text += " request_id " + e.RequestID
	}
	return text
}

// parseResponse returns the data of a successful response, and an *APIError for any other.
func parseResponse(method, path string, status int, raw []byte) (json.RawMessage, error) {
	var body struct {
		Reason    string          `json:"reason"`
		RequestID string          `json:"request_id"`
		Code      *ErrorCode      `json:"code"`
		Message   string          `json:"message"`
		Data      json.RawMessage `json:"data"`
	}
	err := json.Unmarshal(raw, &body)
	if err == nil && status >= 200 && status < 300 && body.Code != nil && *body.Code == 0 {
		return body.Data, nil
	}
	apiErr := &APIError{Method: method, Path: path, Status: status, Body: strings.TrimSpace(string(raw))}
	if err == nil && body.Code != nil {
		apiErr.Code = *body.Code
		apiErr.Reason, apiErr.RequestID, apiErr.Data = body.Reason, body.RequestID, body.Data
		apiErr.Message = withFieldErrors(body.Message, body.Data)
	}
	return nil, apiErr
}

// withFieldErrors adds the fields that failed validation to message.
func withFieldErrors(message string, data json.RawMessage) string {
	var details struct {
		Errors []struct {
			Field   string `json:"field"`
			Message string `json:"message"`
		} `json:"errors"`
	}
	if json.Unmarshal(data, &details) != nil {
		return message
	}
	for _, e := range details.Errors {
		message += fmt.Sprintf("; %s: %s", e.Field, e.Message)
	}
	return message
}
