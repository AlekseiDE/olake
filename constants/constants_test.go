package constants

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSizeFromEnv(t *testing.T) {
	const sizeEnv = "OLAKE_TEST_SIZE_MB"
	const defaultBytes = int64(64) * 1024 * 1024
	testCases := []struct {
		name string
		env  string
		want int64
	}{
		{
			name: "unset keeps the default",
			env:  "",
			want: defaultBytes,
		},
		{
			name: "whole MB",
			env:  "1",
			want: 1024 * 1024,
		},
		{
			name: "zero keeps the default",
			env:  "0",
			want: defaultBytes,
		},
		{
			name: "negative keeps the default",
			env:  "-5",
			want: defaultBytes,
		},
		{
			name: "unit suffix keeps the default",
			env:  "1MB",
			want: defaultBytes,
		},
		{
			name: "a fraction of a MB keeps the default",
			env:  "1.5",
			want: defaultBytes,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(sizeEnv, tc.env)
			assert.Equal(t, tc.want, SizeFromEnv(sizeEnv, defaultBytes))
		})
	}
}
