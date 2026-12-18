package logger

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// timingSwitchForTest sets what OLAKE_TIMING decided at start-up for the rest of t.
func timingSwitchForTest(t *testing.T, enabled bool) {
	t.Helper()
	previous := timingEnabled
	timingEnabled = enabled
	t.Cleanup(func() { timingEnabled = previous })
}

func TestLogTiming(t *testing.T) {
	testCases := []struct {
		name    string
		enabled bool
		elapsed time.Duration
		want    string
	}{
		{
			name:    "logs the span rounded to the millisecond",
			enabled: true,
			elapsed: 1234567 * time.Microsecond,
			want:    "[timing] sync read records: 1.235s",
		},
		{
			name:    "logs nothing without OLAKE_TIMING",
			elapsed: time.Second,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)
			timingSwitchForTest(t, tc.enabled)

			LogTiming("sync", "read records", tc.elapsed)

			if tc.want == "" {
				assert.Empty(t, stdout())
				return
			}
			assertLoggedForTest(t, stdout(), "info", tc.want)
		})
	}
}

func TestTrackTiming(t *testing.T) {
	testCases := []struct {
		name       string
		enabled    bool
		hold       time.Duration
		wantPrefix string
	}{
		{
			name:       "the stop func logs the span since the start",
			enabled:    true,
			hold:       20 * time.Millisecond,
			wantPrefix: "[timing] sync pool shutdown: ",
		},
		{
			name: "logs nothing without OLAKE_TIMING",
			hold: time.Millisecond,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, stdout := initLoggerForTest(t, true)
			timingSwitchForTest(t, tc.enabled)

			stop := TrackTiming("sync", "pool shutdown")
			time.Sleep(tc.hold)
			stop()

			if tc.wantPrefix == "" {
				assert.Empty(t, stdout())
				return
			}
			entries := jsonLogLinesForTest(t, stdout())
			assert.Len(t, entries, 1)
			message, _ := entries[0]["message"].(string)
			assert.True(t, strings.HasPrefix(message, tc.wantPrefix), message)
			elapsed, err := time.ParseDuration(strings.TrimPrefix(message, tc.wantPrefix))
			assert.NoError(t, err)
			assert.GreaterOrEqual(t, elapsed, tc.hold)
		})
	}
}
