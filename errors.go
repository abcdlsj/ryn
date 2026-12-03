package ryn

import (
	"errors"
	"fmt"
	"strings"
)

// ErrorCode is a stable, cross-provider error classification code.
type ErrorCode string

const (
	ErrInvalidConfig         ErrorCode = "invalid_config"
	ErrUnsupportedCapability ErrorCode = "unsupported_capability"
	ErrBinaryNotFound        ErrorCode = "binary_not_found"
	ErrWorkDirInvalid        ErrorCode = "workdir_invalid"
	ErrProcessStartFailed    ErrorCode = "process_start_failed"
	ErrProcessExited         ErrorCode = "process_exited"
	ErrProtocolError         ErrorCode = "protocol_error"
	ErrModelMismatch         ErrorCode = "model_mismatch"
	ErrResumeFailed          ErrorCode = "resume_failed"
	ErrTurnActive            ErrorCode = "turn_active"
	ErrNoActiveTurn          ErrorCode = "no_active_turn"
	ErrBudgetExceeded        ErrorCode = "budget_exceeded"
	ErrAborted               ErrorCode = "aborted"
	ErrTimeout               ErrorCode = "timeout"
	ErrAuthOrUpstream        ErrorCode = "auth_or_upstream"
)

// Error is the structured error type returned by ryn APIs.
// All messages rendered by Error() are redacted by default.
type Error struct {
	Code     ErrorCode `json:"code"`
	Provider Provider  `json:"provider,omitempty"`
	Op       string    `json:"op,omitempty"`
	Message  string    `json:"message"`
	Cause    error     `json:"-"`
}

// NewError creates a redacted structured Error without an underlying cause.
func NewError(code ErrorCode, provider Provider, op, message string) *Error {
	return &Error{
		Code:     code,
		Provider: provider,
		Op:       op,
		Message:  RedactText(message),
	}
}

// WrapError creates a redacted structured Error wrapping cause.
func WrapError(code ErrorCode, provider Provider, op, message string, cause error) *Error {
	return &Error{
		Code:     code,
		Provider: provider,
		Op:       op,
		Message:  RedactText(message),
		Cause:    cause,
	}
}

// Error implements the error interface with redaction by default.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var meta []string
	if e.Code != "" {
		meta = append(meta, string(e.Code))
	}
	if e.Provider != "" {
		meta = append(meta, string(e.Provider))
	}
	if e.Op != "" {
		meta = append(meta, e.Op)
	}

	prefix := "ryn"
	if len(meta) > 0 {
		prefix = fmt.Sprintf("ryn[%s]", strings.Join(meta, "/"))
	}

	msg := RedactText(e.Message)
	if e.Cause != nil {
		causeMsg := RedactText(e.Cause.Error())
		if msg != "" {
			return fmt.Sprintf("%s: %s: %s", prefix, msg, causeMsg)
		}
		return fmt.Sprintf("%s: %s", prefix, causeMsg)
	}
	if msg != "" {
		return fmt.Sprintf("%s: %s", prefix, msg)
	}
	return prefix
}

// Unwrap returns the underlying cause for errors.Is / errors.As.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is supports matching *ryn.Error by ErrorCode via errors.Is.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	if !ok || e == nil || t == nil {
		return false
	}
	return e.Code != "" && e.Code == t.Code
}

// CodeOf extracts the stable ErrorCode from err, or returns "" if err is not a *ryn.Error.
func CodeOf(err error) ErrorCode {
	if err == nil {
		return ""
	}
	var re *Error
	if errors.As(err, &re) {
		return re.Code
	}
	return ""
}

// IsCode reports whether err has the given stable ErrorCode.
func IsCode(err error, code ErrorCode) bool {
	return CodeOf(err) == code
}
