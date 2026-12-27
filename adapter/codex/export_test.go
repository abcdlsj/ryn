package codex

import "time"

// SetTimeoutsForTest overrides internal retry and interrupt timeouts for tests
// and returns a restore function.
func SetTimeoutsForTest(retryWait, interrupt time.Duration) func() {
	prevRetry := retryWaitTimeout
	prevInterrupt := interruptTimeout
	if retryWait >= 0 {
		retryWaitTimeout = retryWait
	}
	if interrupt > 0 {
		interruptTimeout = interrupt
	}
	return func() {
		retryWaitTimeout = prevRetry
		interruptTimeout = prevInterrupt
	}
}
