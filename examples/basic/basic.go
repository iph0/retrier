package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/iph0/retrier"
)

func main() {
	stopSignal := make(chan os.Signal, 1)
	signal.Notify(stopSignal, syscall.SIGINT, syscall.SIGTERM)

	r := retrier.New(
		retrier.Config{
			MaxAttempts: 5,
			RetryPolicy: []time.Duration{
				time.Second,
				5 * time.Second,
				10 * time.Second,
			},
		},
	)

	var wg sync.WaitGroup

	wg.Add(1)
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		defer wg.Done()

		attemptsCnt := 0
		attemptsTillSuccess := 3

		err := r.Do(ctx,
			func(ctx context.Context) *retrier.Error {
				fmt.Println("try operation")
				attemptsCnt++

				if attemptsCnt < attemptsTillSuccess {
					err := errors.New("operation failed")
					return retrier.NewError(err, false)
				}

				fmt.Println("operation done")

				return nil
			},
		)

		if err != nil {
			fmt.Println(err)
		}

		signal.Stop(stopSignal)
		close(stopSignal)
	}()

	<-stopSignal

	cancel()
	r.Stop()
	wg.Wait()

	fmt.Println("Stopped")
}
