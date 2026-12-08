package eventledger

// SetFault installs a crash-point hook for the Dolt contract test and
// returns a function restoring the previous hook.
func SetFault(f func(point string) error) (restore func()) {
	old := fault
	fault = f
	return func() { fault = old }
}
