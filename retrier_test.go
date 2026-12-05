package retrier_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iph0/retrier"
	"github.com/stretchr/testify/assert"
)

const defaultInterval = 3 * time.Nanosecond

func TestError(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		fatal bool
	}{
		{
			name:  "non-fatal error",
			err:   errors.New("foo error"),
			fatal: false,
		},
		{
			name:  "fatal error",
			err:   errors.New("bar error"),
			fatal: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name,
			func(t *testing.T) {
				errObj := retrier.NewError(test.err, test.fatal)

				assert.Equal(t, test.err.Error(), errObj.Error())
				assert.Equal(t, test.fatal, errObj.IsFatal())
			},
		)
	}
}

func TestDo(t *testing.T) {
	tests := []struct {
		name             string
		maxAttempts      int
		retryPolicy      []time.Duration
		endsSuccessfully bool
		returnFatalError bool
		err              error
	}{
		{
			name:             "retries untill success",
			maxAttempts:      3,
			retryPolicy:      []time.Duration{defaultInterval},
			endsSuccessfully: true,
		},
		{
			name:             "retries untill fatal error",
			maxAttempts:      3,
			retryPolicy:      []time.Duration{defaultInterval},
			endsSuccessfully: false,
			returnFatalError: true,
			err:              errors.New("foo error"),
		},
		{
			name:             "retries until maximum attempts",
			maxAttempts:      3,
			retryPolicy:      []time.Duration{defaultInterval},
			endsSuccessfully: false,
			returnFatalError: false,
			err:              errors.New("bar error"),
		},
	}

	for _, test := range tests {
		t.Run(test.name,
			func(t *testing.T) {
				ctx := t.Context()
				attemptsCnt := 0

				retr := retrier.New(
					retrier.Config{
						MaxAttempts: test.maxAttempts,
						RetryPolicy: test.retryPolicy,
					},
				)

				err := retr.Do(ctx,
					func(ctx context.Context) *retrier.Error {
						attemptsCnt++

						if test.endsSuccessfully {
							return nil
						}

						if test.returnFatalError {
							return retrier.NewError(test.err, true)
						}

						return retrier.NewError(test.err, false)
					},
				)

				if test.endsSuccessfully {
					assert.Equal(t, attemptsCnt, 1)
					assert.Nil(t, err)
				} else {
					var retrErr *retrier.Error

					if assert.ErrorAs(t, err, &retrErr) {
						assert.ErrorIs(t, retrErr.Unwrap(), test.err)

						if test.returnFatalError {
							assert.Equal(t, attemptsCnt, 1)
							assert.True(t, retrErr.IsFatal())
						} else {
							assert.Equal(t, attemptsCnt, test.maxAttempts)
							assert.True(t, !retrErr.IsFatal())
						}
					}
				}
			},
		)
	}
}

func TestCancelContext(t *testing.T) {
	synctest.Test(t,
		func(t *testing.T) {
			maxAttempts := 10
			ctx, cancel := context.WithCancel(t.Context())

			retr := retrier.New(
				retrier.Config{
					MaxAttempts: maxAttempts,
					RetryPolicy: []time.Duration{defaultInterval},
				},
			)

			attemptsCnt := 0

			var wg sync.WaitGroup

			wg.Go(
				func() {
					err := retr.Do(ctx,
						func(ctx context.Context) *retrier.Error {
							attemptsCnt++
							err := errors.New("some error")

							return retrier.NewError(err, false)
						},
					)

					assert.NotNil(t, err)
					assert.Less(t, attemptsCnt, maxAttempts)
				},
			)

			synctest.Sleep(defaultInterval)
			cancel()

			wg.Wait()
		},
	)
}

func TestStop(t *testing.T) {
	synctest.Test(t,
		func(t *testing.T) {
			maxAttempts := 10
			ctx := t.Context()

			retr := retrier.New(
				retrier.Config{
					MaxAttempts: maxAttempts,
					RetryPolicy: []time.Duration{defaultInterval},
				},
			)

			attemptsCnt := 0

			var wg sync.WaitGroup

			wg.Go(
				func() {
					err := retr.Do(ctx,
						func(ctx context.Context) *retrier.Error {
							attemptsCnt++
							err := errors.New("some error")

							return retrier.NewError(err, false)
						},
					)

					assert.NotNil(t, err)
					assert.Less(t, attemptsCnt, maxAttempts)
				},
			)

			synctest.Sleep(defaultInterval)
			retr.Stop()

			assert.PanicsWithError(t, "calling method Do() on stopped retrier",
				func() {
					_ = retr.Do(ctx,
						func(ctx context.Context) *retrier.Error {
							return nil
						},
					)
				},
			)

			wg.Wait()
		},
	)
}
