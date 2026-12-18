package safego

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recoveredPanics routes every panic GlobalRecoverHandler receives into the returned channel until the test ends.
func recoveredPanics(t *testing.T) <-chan any {
	t.Helper()
	recovered := make(chan any, 4)
	previous := GlobalRecoverHandler
	GlobalRecoverHandler = func(value any) { recovered <- value }
	t.Cleanup(func() { GlobalRecoverHandler = previous })
	return recovered
}

// receiveWithin returns the next value on ch, failing the test if none arrives in time.
func receiveWithin[T any](t *testing.T, ch <-chan T, wait time.Duration) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(wait):
		require.FailNow(t, "nothing arrived in time", "waited %s", wait)
		var zero T
		return zero
	}
}

func TestRun(t *testing.T) {
	testCases := []struct {
		name string
		// panicValue, when set, is what the function panics with
		panicValue    any
		wantRecovered []any
	}{
		{
			name: "a function that returns runs once and nothing is recovered",
		},
		{
			name:          "a panic goes to the global recover handler and the function is not run again",
			panicValue:    "lost connection",
			wantRecovered: []any{"lost connection"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recovered := recoveredPanics(t)
			var runs atomic.Int32
			finished := make(chan struct{}, 4)

			Run(func() {
				defer func() { finished <- struct{}{} }()
				runs.Add(1)
				if tc.panicValue != nil {
					panic(tc.panicValue)
				}
			})

			receiveWithin(t, finished, time.Second)
			var got []any
			for range tc.wantRecovered {
				got = append(got, receiveWithin(t, recovered, time.Second))
			}
			// a restart would follow at once, as Run sets no restart timeout
			time.Sleep(50 * time.Millisecond)
			assert.Equal(t, tc.wantRecovered, got)
			assert.Equal(t, int32(1), runs.Load())
			assert.Empty(t, recovered)
		})
	}
}

func TestRunWithRestart(t *testing.T) {
	testCases := []struct {
		name          string
		panicValue    any
		wantRestartIn time.Duration
	}{
		{
			name:          "a panicking function runs again two seconds later",
			panicValue:    "lost connection",
			wantRestartIn: 2 * time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recovered := recoveredPanics(t)
			var runs atomic.Int32
			starts := make(chan time.Time, 4)

			RunWithRestart(func() {
				starts <- time.Now()
				if runs.Add(1) == 1 {
					panic(tc.panicValue)
				}
			})

			first := receiveWithin(t, starts, time.Second)
			assert.Equal(t, tc.panicValue, receiveWithin(t, recovered, time.Second))
			second := receiveWithin(t, starts, tc.wantRestartIn+time.Second)
			assert.GreaterOrEqual(t, second.Sub(first), tc.wantRestartIn)
		})
	}
}

func TestExecutionWithRestartTimeout(t *testing.T) {
	testCases := []struct {
		name       string
		panicValue any
		timeout    time.Duration
	}{
		{
			name:       "Run restarts a panicking function after the timeout it is given",
			panicValue: "lost connection",
			timeout:    20 * time.Millisecond,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recovered := recoveredPanics(t)
			var runs atomic.Int32
			starts := make(chan time.Time, 4)
			// the function waits for release, so the timeout is set before it can panic
			release := make(chan struct{})

			execution := Run(func() {
				<-release
				starts <- time.Now()
				if runs.Add(1) == 1 {
					panic(tc.panicValue)
				}
			})
			assert.Same(t, execution, execution.WithRestartTimeout(tc.timeout))
			close(release)

			first := receiveWithin(t, starts, time.Second)
			assert.Equal(t, tc.panicValue, receiveWithin(t, recovered, time.Second))
			second := receiveWithin(t, starts, time.Second)
			assert.GreaterOrEqual(t, second.Sub(first), tc.timeout)
		})
	}
}

func TestRecovery(t *testing.T) {
	testCases := []struct {
		name   string
		action func()
	}{
		{
			name: "a deferred recovery stops a panic, so the caller returns",
			action: func() {
				defer Recovery(false)
				panic("lost connection")
			},
		},
		{
			name: "without a panic it does nothing",
			action: func() {
				defer Recovery(false)
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotPanics(t, tc.action)
		})
	}
}

func TestInsert(t *testing.T) {
	testCases := []struct {
		name       string
		closed     bool
		wantSent   bool
		wantInChan []int
	}{
		{
			name:       "a value goes into an open channel",
			wantSent:   true,
			wantInChan: []int{7},
		},
		{
			name:     "a closed channel refuses the value instead of panicking",
			closed:   true,
			wantSent: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ch := make(chan int, 1)
			if tc.closed {
				close(ch)
			}

			assert.Equal(t, tc.wantSent, Insert(ch, 7))

			if !tc.closed {
				close(ch)
			}
			var inChan []int
			for value := range ch {
				inChan = append(inChan, value)
			}
			assert.Equal(t, tc.wantInChan, inChan)
		})
	}
}

func TestClose(t *testing.T) {
	testCases := []struct {
		name          string
		alreadyClosed bool
		wantRecovered string
	}{
		{
			name: "the channel ends up closed",
		},
		{
			name:          "closing a closed channel reaches the global recover handler, not the caller",
			alreadyClosed: true,
			wantRecovered: "close of closed channel",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			recovered := recoveredPanics(t)
			ch := make(chan int)
			if tc.alreadyClosed {
				close(ch)
			}

			Close(ch)

			if tc.wantRecovered != "" {
				panicValue := receiveWithin(t, recovered, time.Second)
				require.Implements(t, (*error)(nil), panicValue)
				assert.EqualError(t, panicValue.(error), tc.wantRecovered)
				return
			}
			closed := make(chan bool, 1)
			go func() {
				_, open := <-ch
				closed <- !open
			}()
			assert.True(t, receiveWithin(t, closed, time.Second))
		})
	}
}
