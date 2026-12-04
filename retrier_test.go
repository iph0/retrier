package retrier_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/iph0/retrier"
)

func TestDo(t *testing.T) {
	r := retrier.New(
		retrier.Config{
			MaxAttempts: 5,
			RetryPolicy: []time.Duration{time.Nanosecond},
		},
	)

	t.Run("successful_operation",
		func(t *testing.T) {
			ctx := context.Background()

			err := r.Do(ctx,
				func(ctx context.Context) *retrier.Error {
					return nil
				},
			)

			if err != nil {
				t.Error("error returned:", err)
			}
		},
	)

	t.Run("maximum_attempts_reached",
		func(t *testing.T) {
			attemptsCnt := 0
			ctx := context.Background()

			err := r.Do(ctx,
				func(ctx context.Context) *retrier.Error {
					attemptsCnt++
					err := errors.New("some error")

					return retrier.NewError(err, false)
				},
			)

			if err == nil {
				t.Error("no error occurred")
			} else if attemptsCnt != 5 {
				t.Error("unexpected attempts number: ", attemptsCnt)
			}
		},
	)

	t.Run("fatal_error",
		func(t *testing.T) {
			attemptsCnt := 0
			ctx := context.Background()

			err := r.Do(ctx,
				func(ctx context.Context) *retrier.Error {
					attemptsCnt++
					err := errors.New("some error")

					return retrier.NewError(err, true)
				},
			)

			if err == nil {
				t.Error("no error occurred")
			} else if attemptsCnt != 1 {
				t.Error("unexpected attempts number: ", attemptsCnt)
			}
		},
	)

	t.Run("cancel_context",
		func(t *testing.T) {
			var wg sync.WaitGroup

			wg.Add(1)
			ctx, cancel := context.WithCancel(context.Background())
			attemptsCnt := 0
			var err error

			go func() {
				defer wg.Done()

				err = r.Do(ctx,
					func(ctx context.Context) *retrier.Error {
						attemptsCnt++
						err := errors.New("some error")

						return retrier.NewError(err, false)
					},
				)
			}()

			time.Sleep(time.Nanosecond * 3)

			cancel()
			wg.Wait()

			if attemptsCnt == 5 {
				t.Error("maximum attempt reached")
			} else if err == nil {
				t.Error("no error occurred")
			}
		},
	)
}

func TestStop(t *testing.T) {
	r := retrier.New(
		retrier.Config{
			MaxAttempts: 0,
			RetryPolicy: []time.Duration{time.Second * 5},
		},
	)

	t.Run("stop_retrier",
		func(t *testing.T) {
			var wg sync.WaitGroup

			wg.Add(1)
			ctx := context.Background()
			attemptsCnt := 0
			var err error

			go func() {
				defer wg.Done()

				err = r.Do(ctx,
					func(ctx context.Context) *retrier.Error {
						attemptsCnt++
						err := errors.New("some error")

						return retrier.NewError(err, false)
					},
				)
			}()

			time.Sleep(time.Second)

			r.Stop()
			wg.Wait()

			if attemptsCnt == 5 {
				t.Error("maximum attempt reached")
			} else if err == nil {
				t.Error("no error occurred")
			}
		},
	)

	t.Run("after_stop",
		func(t *testing.T) {
			attemptsCnt := 0
			ctx := context.Background()

			shouldPanic(t,
				func() {
					r.Do(ctx,
						func(ctx context.Context) *retrier.Error {
							attemptsCnt++
							err := errors.New("some error")

							return retrier.NewError(err, false)
						},
					)
				},
			)
		},
	)
}

func shouldPanic(t *testing.T, f func()) {
	t.Helper()

	defer func() { recover() }()
	f()

	t.Fatalf("there should be panic")
}
