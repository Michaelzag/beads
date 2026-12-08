package eventledger

// SetFault installs a crash-point hook for the Dolt contract test and
// returns a function restoring the previous hook.
func SetFault(f func(point string) error) (restore func()) {
	old := fault
	fault = f
	return func() { fault = old }
}

// SetFollowerBatchEvents lowers the follower's per-batch native entry budget
// so the contract test can split one publication across batches.
func SetFollowerBatchEvents(n int) (restore func()) {
	old := followerBatchEvents
	followerBatchEvents = n
	return func() { followerBatchEvents = old }
}
