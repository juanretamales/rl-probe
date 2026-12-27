package domain

import "fmt"

// ErrorCode representa un código de error normalizado según PLANNING.md
type ErrorCode string

const (
	ErrConfigurationError   ErrorCode = "CONFIGURATION_ERROR"
	ErrAuthenticationFailed ErrorCode = "AUTHENTICATION_FAILED"
	ErrSourceNotAllowed     ErrorCode = "SOURCE_NOT_ALLOWED"
	ErrTargetNotFound       ErrorCode = "TARGET_NOT_FOUND"
	ErrTargetDisabled       ErrorCode = "TARGET_DISABLED"
	ErrCapabilityDenied     ErrorCode = "CAPABILITY_DENIED"
	ErrScopeDenied          ErrorCode = "SCOPE_DENIED"
	ErrConnectivityError    ErrorCode = "CONNECTIVITY_ERROR"
	ErrCredentialError      ErrorCode = "CREDENTIAL_ERROR"
	ErrQueryError           ErrorCode = "QUERY_ERROR"
	ErrPartialResult        ErrorCode = "PARTIAL_RESULT"
	ErrAuditWriteError      ErrorCode = "AUDIT_WRITE_ERROR"
	ErrRateLimited          ErrorCode = "RATE_LIMITED"
	ErrInternalError        ErrorCode = "INTERNAL_ERROR"
)

// ProbeError representa un error con un código específico conocido por la API
type ProbeError struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
	Err     error     `json:"-"`
}

func (e *ProbeError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("[%s] %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("[%s] %s", e.Code, e.Message)
}

// Unwrap allows errors.Is and errors.As to work
func (e *ProbeError) Unwrap() error {
	return e.Err
}

// NewError creates a new ProbeError
func NewError(code ErrorCode, message string, err error) *ProbeError {
	return &ProbeError{
		Code:    code,
		Message: message,
		Err:     err,
	}
}
