package utils

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// concurrencyProbe records how many executions run at once and which ones ran.
type concurrencyProbe struct {
	mu           sync.Mutex
	active, peak int
	ran          []int
}

func (p *concurrencyProbe) run(one int, hold time.Duration) {
	p.mu.Lock()
	p.active++
	p.peak = max(p.peak, p.active)
	p.mu.Unlock()

	time.Sleep(hold)

	p.mu.Lock()
	p.active--
	p.ran = append(p.ran, one)
	p.mu.Unlock()
}

func sequence(n int) []int {
	out := make([]int, n)
	for i := range n {
		out[i] = i
	}
	return out
}

func TestConcurrentAllRespectsLimit(t *testing.T) {
	testCases := []struct {
		name         string
		elements     int
		concurrency  int
		expectedPeak int
	}{
		{name: "concurrency below 1 runs one at a time", elements: 4, concurrency: 0, expectedPeak: 1},
		{name: "concurrency 1 runs one at a time", elements: 4, concurrency: 1, expectedPeak: 1},
		{name: "concurrency caps the executions in flight", elements: 6, concurrency: 2, expectedPeak: 2},
		{name: "concurrency above the element count", elements: 3, concurrency: 8, expectedPeak: 3},
		{name: "no elements", elements: 0, concurrency: 2, expectedPeak: 0},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			probe := &concurrencyProbe{}
			err := ConcurrentAll(sequence(tc.elements), tc.concurrency, func(one int, _ int) error {
				probe.run(one, 30*time.Millisecond)
				return nil
			})

			require.NoError(t, err)
			assert.ElementsMatch(t, sequence(tc.elements), probe.ran)
			assert.Equal(t, tc.expectedPeak, probe.peak)
		})
	}
}

// With the limit at the element count every execution must be in flight together: each one waits
// until all of them have started, so the test fails unless they overlap.
func TestConcurrentAllOverlaps(t *testing.T) {
	const n = 4
	var started sync.WaitGroup
	started.Add(n)
	allStarted := make(chan struct{})
	go func() {
		started.Wait()
		close(allStarted)
	}()

	err := ConcurrentAll(sequence(n), n, func(int, int) error {
		started.Done()
		select {
		case <-allStarted:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("executions did not overlap")
		}
	})
	require.NoError(t, err)
}

// A failure neither cancels nor skips anything: every element runs, including those scheduled after
// the failure, and every error comes back joined, in array order.
func TestConcurrentAllRunsAllAndJoinsErrors(t *testing.T) {
	errFirst := errors.New("element 1 failed")
	errSecond := errors.New("element 3 failed")
	failures := map[int]error{1: errFirst, 3: errSecond}

	for _, concurrency := range []int{1, 2, 5} {
		t.Run(fmt.Sprintf("concurrency %d", concurrency), func(t *testing.T) {
			probe := &concurrencyProbe{}
			executionNumbers := make([]int, 5)
			err := ConcurrentAll(sequence(5), concurrency, func(one int, executionNumber int) error {
				executionNumbers[one] = executionNumber
				probe.run(one, 5*time.Millisecond)
				return failures[one]
			})

			assert.ElementsMatch(t, sequence(5), probe.ran, "every element runs despite the failures")
			assert.Equal(t, sequence(5), executionNumbers, "each execution gets its element's index")
			require.Error(t, err)
			assert.ErrorIs(t, err, errFirst)
			assert.ErrorIs(t, err, errSecond)
			assert.Equal(t, errors.Join(errFirst, errSecond).Error(), err.Error(), "errors are joined in array order")
		})
	}
}

// countUpTo yields 1, 2, ... last, then fails with err, or exits when err is nil.
func countUpTo(last int, err error) *Next[int] {
	return Yield(func(prev int) (bool, int, error) {
		if prev < last {
			return false, prev + 1, nil
		}
		return err == nil, 0, err
	})
}

func TestConcurrentC(t *testing.T) {
	errIterator := errors.New("iterator failed")
	errExecute := errors.New("execute failed")
	testCases := []struct {
		name            string
		parentCancelled bool
		last            int
		iteratorErr     error
		failOn          int
		wantErr         error
		wantSequences   map[int]int64
	}{
		{
			name:          "runs every yielded element with its sequence",
			last:          4,
			wantSequences: map[int]int64{1: 1, 2: 2, 3: 3, 4: 4},
		},
		{
			name:        "returns the iterator error",
			last:        2,
			iteratorErr: errIterator,
			wantErr:     errIterator,
		},
		{
			name:    "returns an execution error",
			last:    3,
			failOn:  2,
			wantErr: errExecute,
		},
		{
			name:            "schedules nothing once the parent context is canceled",
			parentCancelled: true,
			last:            3,
			wantSequences:   map[int]int64{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.parentCancelled {
				cancel()
			}
			var mu sync.Mutex
			sequences := map[int]int64{}

			err := ConcurrentC(ctx, countUpTo(tc.last, tc.iteratorErr), 2, func(_ context.Context, one int, sequence int64) error {
				mu.Lock()
				defer mu.Unlock()
				sequences[one] = sequence
				if one == tc.failOn {
					return errExecute
				}
				return nil
			})

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, tc.wantSequences, sequences)
		})
	}
}

func TestNextNext(t *testing.T) {
	testCases := []struct {
		name        string
		last        int
		iteratorErr error
		wantYields  int
		wantPrevs   []int
	}{
		{
			name:       "hands each element back to the producer until it exits",
			last:       3,
			wantYields: 3,
			wantPrevs:  []int{0, 1, 2, 3},
		},
		{
			name:        "stops at the producer error",
			last:        2,
			iteratorErr: errors.New("source closed"),
			wantYields:  2,
			wantPrevs:   []int{0, 1, 2},
		},
		{
			name:       "a producer that exits at once yields nothing",
			last:       0,
			wantYields: 0,
			wantPrevs:  []int{0},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var prevs []int
			next := Yield(func(prev int) (bool, int, error) {
				prevs = append(prevs, prev)
				if prev < tc.last {
					return false, prev + 1, nil
				}
				return tc.iteratorErr == nil, 0, tc.iteratorErr
			})

			// The bound stops a producer that never sees its last element from looping forever.
			yields := 0
			for yields <= tc.last && next.Next() {
				yields++
			}

			assert.Equal(t, tc.wantYields, yields)
			assert.Equal(t, tc.wantPrevs, prevs)
		})
	}
}

func TestConcurrentInGroup(t *testing.T) {
	errExecute := errors.New("execute failed")
	testCases := []struct {
		name            string
		parentCancelled bool
		array           []string
		failOn          int
		wantErr         error
		wantRan         map[int]string
	}{
		{
			name:    "runs every element with its index",
			array:   []string{"a", "b", "c"},
			failOn:  -1,
			wantRan: map[int]string{0: "a", 1: "b", 2: "c"},
		},
		{
			name:    "Block returns an execution error",
			array:   []string{"a", "b", "c"},
			failOn:  1,
			wantErr: errExecute,
		},
		{
			name:            "schedules nothing once the group is canceled",
			parentCancelled: true,
			array:           []string{"a", "b"},
			failOn:          -1,
			wantRan:         map[int]string{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.parentCancelled {
				cancel()
			}
			group := NewCGroup(ctx)
			var mu sync.Mutex
			ran := map[int]string{}

			ConcurrentInGroup(group, tc.array, func(_ context.Context, index int, one string) error {
				mu.Lock()
				defer mu.Unlock()
				ran[index] = one
				if index == tc.failOn {
					return errExecute
				}
				return nil
			})
			err := group.Block()

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantRan, ran)
		})
	}
}
