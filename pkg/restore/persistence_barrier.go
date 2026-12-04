package restore

import "sync"

// beginPersistence keeps disk publication inside the restore lifetime. Both the
// resume path and cleanup can join it; every join observes the same result.
func beginPersistence(persist func() error) func() error {
	done := make(chan struct{})
	var result error
	go func() { result = persist(); close(done) }()
	return func() error { <-done; return result }
}

// resumeAfterPersistence is the strict-mode boundary before releasing vCPUs.
// The explicit asynchronous startup mode instead joins before capture and
// cleanup, and terminates the running VM if publication fails.
func resumeAfterPersistence(wait func() error, resume func() error) error {
	if err := wait(); err != nil {
		return err
	}
	return resume()
}

// newPublicationGate separates validation from durable publication. An error
// before validation releases waiters with the error, never with success.
func newPublicationGate() (func(error), func() error) {
	done := make(chan struct{})
	var once sync.Once
	var result error
	signal := func(err error) { once.Do(func() { result = err; close(done) }) }
	return signal, func() error { <-done; return result }
}
