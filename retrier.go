// Package retrier for retry any operations by timer.
package retrier

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

var defaultInterval = time.Second * 5
var defaultRetryPolicy = []time.Duration{defaultInterval}

// Retrier type represents a retrier instance.
type Retrier struct {
	config  Config
	stop    chan struct{}
	stopped bool
	m       *sync.Mutex
}

// Config reperesents configuration parameters of retrier.
type Config struct {
	MaxAttempts int
	RetryPolicy []time.Duration
}

// New method creates new retrier.
func New(config Config) *Retrier {
	if len(config.RetryPolicy) == 0 {
		config.RetryPolicy = defaultRetryPolicy
	} else {
		for i := 0; i < len(config.RetryPolicy); i++ {
			if config.RetryPolicy[i] <= 0 {
				config.RetryPolicy[i] = defaultInterval
			}
		}
	}

	return &Retrier{
		config: config,
		stop:   make(chan struct{}),
		m:      &sync.Mutex{},
	}
}

// Do function executes an operation and retry it if operation was failed.
func (r *Retrier) Do(ctx context.Context, f func(ctx context.Context) *Error) error {
	if r.isStopped() {
		panic("calling method Do() on stopped retrier")
	}

	attempts := 0

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err := f(ctx)
		attempts++

		if err == nil {
			return nil
		}

		if err.IsFatal() ||
			(r.config.MaxAttempts > 0 && attempts >= r.config.MaxAttempts) ||
			r.isStopped() {

			return err.err
		}

		interval := r.getNextInterval(attempts)
		t := time.NewTimer(interval)

		select {
		case <-r.stop:
			t.Stop()
			return err.err
		case <-ctx.Done():
			t.Stop()
			return err.err
		case <-t.C:
		}
	}
}

// Stop method stops all retries.
func (r *Retrier) Stop() {
	r.m.Lock()
	defer r.m.Unlock()

	if r.stopped {
		return
	}

	close(r.stop)
	r.stopped = true
}

func (r *Retrier) getNextInterval(attemptNum int) time.Duration {
	i := attemptNum - 1
	maxIndex := len(r.config.RetryPolicy) - 1

	if i > maxIndex {
		i = maxIndex
	}

	interval := int64(r.config.RetryPolicy[i])

	return time.Duration(interval/2 + rand.Int63n(interval))
}

func (r *Retrier) isStopped() bool {
	r.m.Lock()
	defer r.m.Unlock()

	return r.stopped
}
