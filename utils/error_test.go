package utils

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stepResults builds one function per result, each counting its call in calls before returning its result.
func stepResults(calls *atomic.Int32, results ...error) []func() error {
	functions := make([]func() error, 0, len(results))
	for _, result := range results {
		functions = append(functions, func() error {
			calls.Add(1)
			return result
		})
	}
	return functions
}

func TestErrExec(t *testing.T) {
	errFirst := errors.New("first failed")
	testCases := []struct {
		name    string
		results []error
		wantErr error
	}{
		{
			name:    "every function succeeds",
			results: []error{nil, nil, nil},
			wantErr: nil,
		},
		{
			name:    "one function fails",
			results: []error{nil, errFirst, nil},
			wantErr: errFirst,
		},
		{
			name:    "no functions",
			results: nil,
			wantErr: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			err := ErrExec(stepResults(&calls, tc.results...)...)

			assert.Equal(t, tc.wantErr, err)
			assert.Equal(t, len(tc.results), int(calls.Load()), "every function runs")
		})
	}
}

func TestErrExecSequential(t *testing.T) {
	errFirst := errors.New("first failed")
	errSecond := errors.New("second failed")
	testCases := []struct {
		name     string
		results  []error
		wantErrs []error
	}{
		{
			name:     "every function succeeds",
			results:  []error{nil, nil},
			wantErrs: nil,
		},
		{
			name:     "a failure does not stop the functions after it",
			results:  []error{errFirst, nil, errSecond},
			wantErrs: []error{errFirst, errSecond},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			err := ErrExecSequential(stepResults(&calls, tc.results...)...)

			assert.Equal(t, len(tc.results), int(calls.Load()), "every function runs")
			if tc.wantErrs == nil {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tc.wantErrs {
				assert.ErrorIs(t, err, want)
			}
		})
	}
}

func TestErrExecFormat(t *testing.T) {
	errWrite := errors.New("disk full")
	testCases := []struct {
		name    string
		format  string
		result  error
		wantErr string
	}{
		{
			name:    "a failure is wrapped with the format",
			format:  "failed to flush batch: %w",
			result:  errWrite,
			wantErr: "failed to flush batch: disk full",
		},
		{
			name:   "success stays nil",
			format: "failed to flush batch: %w",
			result: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			err := ErrExecFormat(tc.format, stepResults(&calls, tc.result)[0])()

			assert.Equal(t, int32(1), calls.Load())
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
			assert.ErrorIs(t, err, tc.result)
		})
	}
}
