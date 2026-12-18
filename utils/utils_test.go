package utils

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReformat(t *testing.T) {
	tests := []struct {
		name     string
		key      string
		expected string
	}{
		{
			name:     "empty",
			key:      "",
			expected: "",
		},
		{
			name:     "lowercases letters",
			key:      "ColumnName",
			expected: "columnname",
		},
		{
			name:     "keeps digits",
			key:      "col_2024",
			expected: "col_2024",
		},
		{
			name:     "replaces spaces and punctuation",
			key:      "order id (usd)",
			expected: "order_id__usd_",
		},
		{
			name:     "replaces every special symbol",
			key:      "a-b.c$d",
			expected: "a_b_c_d",
		},
		{
			name:     "digits only",
			key:      "12345",
			expected: "12345",
		},
		{
			name:     "all special",
			key:      "!@#",
			expected: "___",
		},
		// non-ascii letters are not in the accepted set, and one rune yields one underscore
		{
			name:     "accented letter",
			key:      "café",
			expected: "caf_",
		},
		{
			name:     "accented letter inside a word",
			key:      "naïve",
			expected: "na_ve",
		},
		{
			name:     "cyrillic",
			key:      "цена",
			expected: "____",
		},
		{
			name:     "emoji",
			key:      "a🙂b",
			expected: "a_b",
		},
		{
			name:     "full width digit",
			key:      "col１",
			expected: "col_",
		},
		{
			name:     "full width letters",
			key:      "ＦＵＬＬ",
			expected: "____",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, Reformat(tc.key))
		})
	}
}

// TestGetKeysHashBytes asserts that binary primary keys produce a text olake id: hex for a single
// key, and hex inside the composite hash input, so a key with non-UTF-8 bytes never reaches a
// proto string field.
func TestGetKeysHashBytes(t *testing.T) {
	key := []byte{0xff, 0x00, 0x80}
	composite := map[string]any{"a": []byte{0xff}, "b": "x"}

	testCases := []struct {
		name         string
		stateVersion int
		record       map[string]any
		keys         []string
		expected     string
	}{
		{
			name:         "single binary key is its hex",
			stateVersion: constants.LatestStateVersion,
			record:       map[string]any{"id": key},
			keys:         []string{"id"},
			expected:     "ff0080",
		},
		{
			name:         "non-binary keys are unchanged",
			stateVersion: constants.LatestStateVersion,
			record:       map[string]any{"id": 42},
			keys:         []string{"id"},
			expected:     "42",
		},
		{
			name:         "composite keys hash the hex form of byte values",
			stateVersion: constants.LatestStateVersion,
			record:       composite,
			keys:         []string{"a", "b"},
			expected:     GetKeysHash(map[string]any{"a": "ff", "b": "x"}, "a", "b"),
		},
		{
			name:         "state written before version 8 hashed the printed form of a byte key",
			stateVersion: 7,
			record:       map[string]any{"id": key},
			keys:         []string{"id"},
			expected:     fmt.Sprintf("%v", key),
		},
		{
			name:         "composite keys hash the printed form before version 8",
			stateVersion: 7,
			record:       composite,
			keys:         []string{"a", "b"},
			expected:     GetKeysHash(map[string]any{"a": fmt.Sprintf("%v", []byte{0xff}), "b": "x"}, "a", "b"),
		},
	}

	old := constants.LoadedStateVersion
	t.Cleanup(func() { constants.LoadedStateVersion = old })

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			constants.LoadedStateVersion = tc.stateVersion
			assert.Equal(t, tc.expected, GetKeysHash(tc.record, tc.keys...))
		})
	}
}

func TestGetKeysHash(t *testing.T) {
	record := map[string]interface{}{
		"id":      42,
		"name":    "olake",
		"deleted": false,
	}

	t.Run("single key returns the value itself", func(t *testing.T) {
		assert.Equal(t, "42", GetKeysHash(record, "id"))
	})

	t.Run("single missing key falls through to the hash", func(t *testing.T) {
		got := GetKeysHash(record, "absent")
		assert.Len(t, got, 32)
		// a missing key hashes as its nil value, so any other record missing it hashes the same
		assert.Equal(t, GetKeysHash(map[string]interface{}{"other": 5}, "absent"), got)
	})

	t.Run("hashes the values, not the key names", func(t *testing.T) {
		assert.Equal(t,
			GetKeysHash(map[string]interface{}{"x": 1, "y": 2}, "x", "y"),
			GetKeysHash(map[string]interface{}{"p": 1, "q": 2}, "p", "q"))
	})

	t.Run("values are taken in key order", func(t *testing.T) {
		assert.NotEqual(t,
			GetKeysHash(map[string]interface{}{"x": 1, "y": 2}, "x", "y"),
			GetKeysHash(map[string]interface{}{"x": 2, "y": 1}, "x", "y"))
	})

	t.Run("key order does not change the hash", func(t *testing.T) {
		assert.Equal(t, GetKeysHash(record, "id", "name"), GetKeysHash(record, "name", "id"))
	})

	t.Run("no keys hashes the whole record", func(t *testing.T) {
		assert.Equal(t, GetHash(record), GetKeysHash(record))
	})

	t.Run("different values give different hashes", func(t *testing.T) {
		other := map[string]interface{}{"id": 43, "name": "olake"}
		assert.NotEqual(t, GetKeysHash(record, "id", "name"), GetKeysHash(other, "id", "name"))
	})

	t.Run("nil and missing values are indistinguishable", func(t *testing.T) {
		withNil := map[string]interface{}{"id": nil, "name": "olake"}
		withMissing := map[string]interface{}{"name": "olake"}
		assert.Equal(t, GetKeysHash(withNil, "id", "name"), GetKeysHash(withMissing, "id", "name"))
	})
}

func TestGetHash(t *testing.T) {
	testCases := []struct {
		name     string
		record   map[string]interface{}
		expected string
	}{
		{
			name:     "single column is the value itself",
			record:   map[string]interface{}{"a": 1},
			expected: "1",
		},
		{
			// md5 of "1|2|3|4|": values joined in sorted key order, whatever order the map yields
			name:     "values are hashed in sorted key order",
			record:   map[string]interface{}{"d": 4, "b": 2, "c": 3, "a": 1},
			expected: "0504c47dbfa7434aacfb2a50b9aafc0a",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, GetHash(tc.record))
		})
	}
}

func TestIsType(t *testing.T) {
	testCases := []struct {
		name      string
		dataType  string
		pattern   string
		numParams int
		ok        bool
		params    []int
	}{
		{
			name:      "one parameter",
			dataType:  "fixed_binary(16)",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        true,
			params:    []int{16},
		},
		{
			name:      "iceberg spelling",
			dataType:  "fixed[16]",
			pattern:   "fixed[%d]",
			numParams: 1,
			ok:        true,
			params:    []int{16},
		},
		{
			name:      "two parameters",
			dataType:  "decimal(9,2)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        true,
			params:    []int{9, 2},
		},
		{
			name:      "zero is a parameter",
			dataType:  "decimal(38,0)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        true,
			params:    []int{38, 0},
		},
		{
			name:      "parameters are not range checked",
			dataType:  "decimal(2,9)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        true,
			params:    []int{2, 9},
		},
		{
			name:      "a space must be in the pattern",
			dataType:  "decimal(9, 2)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "a spaced pattern",
			dataType:  "decimal(9, 2)",
			pattern:   "decimal(%d, %d)",
			numParams: 2,
			ok:        true,
			params:    []int{9, 2},
		},
		{
			name:      "too few parameters",
			dataType:  "decimal(9)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "too many parameters",
			dataType:  "decimal(9,2,3)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "numParams disagrees with the pattern",
			dataType:  "fixed_binary(16)",
			pattern:   "fixed_binary(%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "negative parameter",
			dataType:  "decimal(9,-1)",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "fractional parameter",
			dataType:  "fixed_binary(1.5)",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "empty parameter",
			dataType:  "fixed_binary()",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "overflowing parameter",
			dataType:  "fixed_binary(99999999999999999999)",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "unclosed",
			dataType:  "fixed[16",
			pattern:   "fixed[%d]",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "trailing text",
			dataType:  "fixed_binary(16)x",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "another family",
			dataType:  "fixed[16]",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "the bare family name",
			dataType:  "decimal",
			pattern:   "decimal(%d,%d)",
			numParams: 2,
			ok:        false,
		},
		{
			name:      "empty type",
			dataType:  "",
			pattern:   "fixed_binary(%d)",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "a pattern without parameters matches itself",
			dataType:  "binary",
			pattern:   "binary",
			numParams: 0,
			ok:        true,
		},
		{
			name:      "a pattern without parameters has none to return",
			dataType:  "binary",
			pattern:   "binary",
			numParams: 1,
			ok:        false,
		},
		{
			name:      "more parameters than fit on the stack",
			dataType:  "t(1,2,3,4,5)",
			pattern:   "t(%d,%d,%d,%d,%d)",
			numParams: 5,
			ok:        true,
			params:    []int{1, 2, 3, 4, 5},
		},
		{
			name:      "the pattern has more parameters than numParams",
			dataType:  "decimal(9,2)",
			pattern:   "decimal(%d,%d)",
			numParams: 1,
			ok:        false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ok, params := IsType(tc.dataType, tc.pattern, tc.numParams)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.params, params)

			scanned := make([]int, tc.numParams)
			assert.Equal(t, tc.ok, ScanType(tc.dataType, tc.pattern, scanned))
			if tc.ok && tc.numParams > 0 {
				assert.Equal(t, tc.params, scanned)
			}
		})
	}
}

func TestHumanDuration(t *testing.T) {
	tests := []struct {
		name     string
		in       time.Duration
		expected string
	}{
		{name: "zero", in: 0, expected: "0 seconds"},
		{name: "one second", in: time.Second, expected: "1 second"},
		{name: "seconds", in: 45 * time.Second, expected: "45 seconds"},
		{name: "one minute", in: time.Minute, expected: "1 minute"},
		{name: "fractional minutes", in: 90 * time.Second, expected: "1.5 minutes"},
		{name: "just under an hour", in: 59 * time.Minute, expected: "59 minutes"},
		{name: "one hour", in: time.Hour, expected: "1 hour"},
		{name: "fractional hours", in: 90 * time.Minute, expected: "1.5 hours"},
		{name: "hours", in: 12 * time.Hour, expected: "12 hours"},
		{name: "one day", in: 24 * time.Hour, expected: "1 day"},
		{name: "fractional days", in: 36 * time.Hour, expected: "1.5 days"},
		{name: "days", in: 7 * 24 * time.Hour, expected: "7 days"},
		{name: "fractional days rounded", in: 180 * time.Hour, expected: "7.5 days"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, HumanDuration(tc.in))
		})
	}
}

func TestUpdateMethodType(t *testing.T) {
	tests := []struct {
		name     string
		in       any
		expected string
	}{
		// absent: configs saved before a driver had update_method
		{name: "nil", in: nil, expected: ""},
		{name: "cdc", in: map[string]any{"type": "CDC"}, expected: "CDC"},
		{name: "standalone", in: map[string]any{"type": "Standalone"}, expected: "Standalone"},
		{
			name:     "cdc with settings",
			in:       map[string]any{"type": "CDC", "initial_wait_time": 120},
			expected: "CDC",
		},
		// a legacy object without the discriminator reads as absent
		{name: "no type key", in: map[string]any{"initial_wait_time": 120}, expected: ""},
		{name: "not an object", in: "CDC", expected: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, UpdateMethodType(tc.in))
		})
	}
}

func TestUnmarshal(t *testing.T) {
	type sslConfig struct {
		Mode string `json:"mode"`
	}
	type config struct {
		Port  int               `json:"port"`
		SSL   sslConfig         `json:"ssl"`
		Hosts []map[string]bool `json:"hosts"`
	}

	testCases := []struct {
		name    string
		from    any
		want    config
		wantErr string
	}{
		{
			name: "viper's inner maps with non-string keys fill nested fields",
			from: map[string]any{
				"port":  1521,
				"ssl":   map[any]any{"mode": "require"},
				"hosts": []any{map[any]any{"primary": true}},
			},
			want: config{
				Port:  1521,
				SSL:   sslConfig{Mode: "require"},
				Hosts: []map[string]bool{{"primary": true}},
			},
		},
		{
			name: "a value JSON cannot hold is refused",
			from: map[string]any{
				"port": make(chan int),
			},
			wantErr: "error marshaling object",
		},
		{
			name: "a value the field cannot take is refused",
			from: map[string]any{
				"port": "not a port",
			},
			wantErr: "error unmarshalling from object",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var got config

			err := Unmarshal(tc.from, &got)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestUnmarshalFile(t *testing.T) {
	const config = `{"host":"db.internal"}`
	// configFile writes content to a file of its own and returns the file's path
	configFile := func(t *testing.T, content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "config.json")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}

	testCases := []struct {
		name      string
		key       string
		credsFile bool
		path      func(t *testing.T) string
		want      map[string]any
		wantCode  string
	}{
		{
			name: "a config file is parsed",
			path: func(t *testing.T) string {
				return configFile(t, config)
			},
			want: map[string]any{"host": "db.internal"},
		},
		{
			name:      "a credentials file sealed with the key is decrypted, then parsed",
			key:       "s3cr3t",
			credsFile: true,
			path: func(t *testing.T) string {
				return configFile(t, sealedConfig(t, "s3cr3t", config))
			},
			want: map[string]any{"host": "db.internal"},
		},
		{
			name: "the key leaves a file that holds no credentials as it is",
			key:  "s3cr3t",
			path: func(t *testing.T) string {
				return configFile(t, config)
			},
			want: map[string]any{"host": "db.internal"},
		},
		{
			name:      "a credentials file sealed with another key is refused as undecryptable",
			key:       "s3cr3t",
			credsFile: true,
			path: func(t *testing.T) string {
				return configFile(t, sealedConfig(t, "an0ther", config))
			},
			wantCode: "config.decrypt_failed",
		},
		{
			name: "a folder in place of the file is refused as unreadable",
			path: func(t *testing.T) string {
				return t.TempDir()
			},
			wantCode: "config.file_unreadable",
		},
		{
			name: "a file that is not JSON is refused as malformed",
			path: func(t *testing.T) string {
				return configFile(t, "host: db.internal")
			},
			wantCode: "config.malformed_json",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			encryptionKey(t, tc.key)
			var got map[string]any

			err := UnmarshalFile(tc.path(t), &got, tc.credsFile)

			if tc.wantCode != "" {
				require.Error(t, err)
				assert.Equal(t, tc.wantCode, errs.From(err).Code)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestAddConstantToInterface(t *testing.T) {
	testCases := []struct {
		name      string
		value     any
		increment int
		want      any
		wantErr   string
	}{
		{
			name:      "an int stays an int",
			value:     10,
			increment: 5,
			want:      15,
		},
		{
			name:      "an int64 stays an int64",
			value:     int64(10),
			increment: 5,
			want:      int64(15),
		},
		{
			name:      "a float32 stays a float32",
			value:     float32(1.5),
			increment: 2,
			want:      float32(3.5),
		},
		{
			name:      "a float64 stays a float64",
			value:     1.5,
			increment: 2,
			want:      3.5,
		},
		{
			name:      "a string is refused",
			value:     "10",
			increment: 5,
			wantErr:   "unsupported type string",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := AddConstantToInterface(tc.value, tc.increment)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestComputeConfigHash(t *testing.T) {
	folder := t.TempDir()
	source := filepath.Join(folder, "source.json")
	destination := filepath.Join(folder, "destination.json")
	require.NoError(t, os.WriteFile(source, []byte(`{"host":"db.internal"}`), 0o600))
	require.NoError(t, os.WriteFile(destination, []byte(`{"type":"PARQUET"}`), 0o600))
	both := sha256.Sum256([]byte(`{"host":"db.internal"}{"type":"PARQUET"}`))

	testCases := []struct {
		name        string
		source      string
		destination string
		want        string
	}{
		{
			name:        "both configs hash together, source first",
			source:      source,
			destination: destination,
			want:        hex.EncodeToString(both[:]),
		},
		{
			name:        "no destination config means no hash",
			source:      source,
			destination: "",
			want:        "",
		},
		{
			name:        "an unreadable source config means no hash",
			source:      filepath.Join(folder, "missing.json"),
			destination: destination,
			want:        "",
		},
		{
			name:        "an unreadable destination config means no hash",
			source:      source,
			destination: filepath.Join(folder, "missing.json"),
			want:        "",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ComputeConfigHash(tc.source, tc.destination))
		})
	}
}

// scriptedCalls fails its first calls with failures, in order, then succeeds, noting when each call ran.
type scriptedCalls struct {
	failures []error
	// cancelOn is the call that cancels the context, counting from 1; 0 never cancels
	cancelOn int
	cancel   context.CancelFunc
	times    []time.Time
}

func (s *scriptedCalls) call(context.Context) error {
	s.times = append(s.times, time.Now())
	if len(s.times) == s.cancelOn {
		s.cancel()
	}
	if len(s.times) <= len(s.failures) {
		return s.failures[len(s.times)-1]
	}
	return nil
}

func TestRetryWithSkip(t *testing.T) {
	rateLimited := errors.New("rate limited")
	denied := errors.New("access denied")

	testCases := []struct {
		name        string
		maxRetries  int
		sleep       time.Duration
		failures    []error
		shouldRetry func(error) bool
		// canceled cancels the context before the first call
		canceled  bool
		cancelOn  int
		wantCalls int
		// wantMinGaps are the least waits before each retry
		wantMinGaps []time.Duration
		wantErr     error
	}{
		{
			name:        "a failing call is retried after a backoff that grows by the sleep each time",
			maxRetries:  2,
			sleep:       20 * time.Millisecond,
			failures:    []error{rateLimited, rateLimited},
			wantCalls:   3,
			wantMinGaps: []time.Duration{20 * time.Millisecond, 40 * time.Millisecond},
		},
		{
			name:       "the last error comes back once the retries run out",
			maxRetries: 2,
			sleep:      time.Millisecond,
			failures:   []error{rateLimited, rateLimited, rateLimited},
			wantCalls:  3,
			wantErr:    rateLimited,
		},
		{
			name:       "an error shouldRetry refuses comes back without a retry",
			maxRetries: 2,
			sleep:      time.Millisecond,
			failures:   []error{denied},
			shouldRetry: func(err error) bool {
				return !errors.Is(err, denied)
			},
			wantCalls: 1,
			wantErr:   denied,
		},
		{
			name:       "a canceled context stops before the first call",
			maxRetries: 2,
			sleep:      time.Millisecond,
			canceled:   true,
			wantCalls:  0,
			wantErr:    context.Canceled,
		},
		{
			name:       "canceling during the backoff stops the retries",
			maxRetries: 2,
			sleep:      2 * time.Second,
			failures:   []error{rateLimited},
			cancelOn:   1,
			wantCalls:  1,
			wantErr:    context.Canceled,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			calls := &scriptedCalls{failures: tc.failures, cancelOn: tc.cancelOn, cancel: cancel}

			err := RetryWithSkip(ctx, tc.maxRetries, tc.sleep, tc.shouldRetry, calls.call)

			assert.ErrorIs(t, err, tc.wantErr)
			require.Len(t, calls.times, tc.wantCalls)
			for i, gap := range tc.wantMinGaps {
				assert.GreaterOrEqual(t, calls.times[i+1].Sub(calls.times[i]), gap)
			}
		})
	}
}

func TestRetryOnBackoff(t *testing.T) {
	rateLimited := errors.New("rate limited")
	badCredentials := fmt.Errorf("%w: invalid credentials", constants.ErrNonRetryable)

	testCases := []struct {
		name     string
		attempts int
		sleep    time.Duration
		failures []error
		cancelOn int
		// wantMinGaps are the least waits before each retry
		wantMinGaps []time.Duration
		wantCalls   int
		wantErr     error
	}{
		{
			name:        "a failing call is retried after a sleep that doubles each time",
			attempts:    2,
			sleep:       20 * time.Millisecond,
			failures:    []error{rateLimited, rateLimited},
			wantMinGaps: []time.Duration{20 * time.Millisecond, 40 * time.Millisecond},
			wantCalls:   3,
		},
		{
			name:      "the last error comes back once the attempts run out",
			attempts:  1,
			sleep:     time.Millisecond,
			failures:  []error{rateLimited, rateLimited},
			wantCalls: 2,
			wantErr:   rateLimited,
		},
		{
			name:      "a non-retryable error comes back without a retry",
			attempts:  2,
			sleep:     time.Millisecond,
			failures:  []error{badCredentials},
			wantCalls: 1,
			wantErr:   badCredentials,
		},
		{
			name:      "canceling during the backoff stops the retries",
			attempts:  2,
			sleep:     2 * time.Second,
			failures:  []error{rateLimited},
			cancelOn:  1,
			wantCalls: 1,
			wantErr:   context.Canceled,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := &scriptedCalls{failures: tc.failures, cancelOn: tc.cancelOn, cancel: cancel}

			err := RetryOnBackoff(ctx, tc.attempts, tc.sleep, calls.call)

			assert.ErrorIs(t, err, tc.wantErr)
			require.Len(t, calls.times, tc.wantCalls)
			for i, gap := range tc.wantMinGaps {
				assert.GreaterOrEqual(t, calls.times[i+1].Sub(calls.times[i]), gap)
			}
		})
	}
}

func TestAbsolute(t *testing.T) {
	testCases := []struct {
		name  string
		value int
		want  int
	}{
		{
			name:  "negative becomes positive",
			value: -7,
			want:  7,
		},
		{
			name:  "positive is unchanged",
			value: 7,
			want:  7,
		},
		{
			name:  "zero is unchanged",
			value: 0,
			want:  0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, Absolute(tc.value))
		})
	}
}

func TestIsValidSubcommand(t *testing.T) {
	testCases := []struct {
		name    string
		invoked []string
		sub     string
		want    bool
	}{
		{
			name: "the name a command is declared with",
			sub:  "sync",
			want: true,
		},
		{
			name: "a name no command declares",
			sub:  "replicate",
			want: false,
		},
		{
			name:    "the alias a command was called as",
			invoked: []string{"run"},
			sub:     "run",
			want:    true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sync := &cobra.Command{Use: "sync", Aliases: []string{"run"}, RunE: func(*cobra.Command, []string) error { return nil }}
			root := &cobra.Command{Use: "olake"}
			root.AddCommand(sync)
			if tc.invoked != nil {
				root.SetArgs(tc.invoked)
				require.NoError(t, root.Execute())
			}

			assert.Equal(t, tc.want, IsValidSubcommand([]*cobra.Command{sync}, tc.sub))
		})
	}
}

func TestExistInArray(t *testing.T) {
	testCases := []struct {
		name  string
		set   []string
		value string
		want  bool
	}{
		{
			name:  "a member",
			set:   []string{"cdc", "incremental"},
			value: "incremental",
			want:  true,
		},
		{
			name:  "not a member",
			set:   []string{"cdc", "incremental"},
			value: "full_refresh",
			want:  false,
		},
		{
			name:  "an empty set",
			set:   nil,
			value: "cdc",
			want:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ExistInArray(tc.set, tc.value))
		})
	}
}

func TestAverage(t *testing.T) {
	testCases := []struct {
		name   string
		values []int64
		want   float64
	}{
		{
			name:   "no values average to zero",
			values: nil,
			want:   0,
		},
		{
			name:   "a fractional mean",
			values: []int64{1, 2, 3, 4},
			want:   2.5,
		},
		{
			name:   "negative values",
			values: []int64{-3, 3, -6},
			want:   -2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.InDelta(t, tc.want, Average(tc.values), 1e-9)
		})
	}
}

func TestIsInstance(t *testing.T) {
	testCases := []struct {
		name string
		val  any
		kind reflect.Kind
		want bool
	}{
		{
			name: "a map is a map",
			val:  map[string]any{"a": 1},
			kind: reflect.Map,
			want: true,
		},
		{
			name: "an int is not a string",
			val:  1,
			kind: reflect.String,
			want: false,
		},
		{
			name: "nil is invalid",
			val:  nil,
			kind: reflect.Invalid,
			want: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsInstance(tc.val, tc.kind))
		})
	}
}

func TestIsSubset(t *testing.T) {
	testCases := []struct {
		name   string
		set    []string
		subset []string
		want   bool
	}{
		{
			name:   "every element is in the set",
			set:    []string{"a", "b", "c"},
			subset: []string{"c", "a"},
			want:   true,
		},
		{
			name:   "one element is missing",
			set:    []string{"a", "b"},
			subset: []string{"a", "z"},
			want:   false,
		},
		{
			name:   "the empty subset",
			set:    []string{"a"},
			subset: nil,
			want:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsSubset(tc.set, tc.subset))
		})
	}
}

func TestNormalizedEqual(t *testing.T) {
	testCases := []struct {
		name  string
		left  string
		right string
		want  bool
	}{
		{
			name:  "whitespace is ignored",
			left:  "{\n\t\"a\": 1,\n\t\"b\": [1, 2]\n}",
			right: `{"a":1,"b":[1,2]}`,
			want:  true,
		},
		{
			name:  "key order is ignored",
			left:  `{"a":1,"b":2}`,
			right: `{"b":2,"a":1}`,
			want:  true,
		},
		{
			name:  "text around the object is ignored",
			left:  `catalog: {"a":1} end`,
			right: `{"a":1}`,
			want:  true,
		},
		{
			name:  "a different value",
			left:  `{"a":1}`,
			right: `{"a":2}`,
			want:  false,
		},
		{
			name:  "a different length",
			left:  `{"a":1}`,
			right: `{"a":10}`,
			want:  false,
		},
		{
			name:  "the left side holds no object",
			left:  `[1]`,
			right: `{"a":1}`,
			want:  false,
		},
		{
			name:  "the right side holds no object",
			left:  `{"a":1}`,
			right: `}{`,
			want:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NormalizedEqual(tc.left, tc.right))
		})
	}
}

func TestIsOfType(t *testing.T) {
	testCases := []struct {
		name        string
		object      any
		decidingKey string
		want        bool
		wantErr     bool
	}{
		{
			name:        "the key is present",
			object:      map[string]any{"replication_slot": "olake"},
			decidingKey: "replication_slot",
			want:        true,
		},
		{
			name:        "the key is absent",
			object:      map[string]any{"initial_wait_time": 10},
			decidingKey: "replication_slot",
			want:        false,
		},
		{
			name:        "an object that is not a JSON object",
			object:      []string{"replication_slot"},
			decidingKey: "replication_slot",
			wantErr:     true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := IsOfType(tc.object, tc.decidingKey)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestStreamIdentifier(t *testing.T) {
	testCases := []struct {
		name      string
		stream    string
		namespace string
		want      string
	}{
		{
			name:      "namespaced",
			stream:    "orders",
			namespace: "public",
			want:      "public.orders",
		},
		{
			name:   "no namespace",
			stream: "orders",
			want:   "orders",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, StreamIdentifier(tc.stream, tc.namespace))
		})
	}
}
