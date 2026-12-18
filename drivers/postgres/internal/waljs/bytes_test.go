package waljs

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// Postgres stores a numeric as a 3-byte header and 2 bytes per base-10000 digit group, grouped from the decimal point.
func TestNumericBinaryBytes(t *testing.T) {
	testCases := []struct {
		name  string
		value string
		want  int64
	}{
		{
			name:  "an empty value is the header alone",
			value: "",
			want:  3,
		},
		{
			name:  "NaN is the header alone",
			value: "NaN",
			want:  3,
		},
		{
			name:  "infinity is the header alone",
			value: "Infinity",
			want:  3,
		},
		{
			name:  "negative infinity is the header alone",
			value: "-Infinity",
			want:  3,
		},
		{
			name:  "zero has no digit groups",
			value: "0",
			want:  3,
		},
		{
			name:  "an integer of four digits is one group",
			value: "1234",
			want:  5,
		},
		{
			name:  "an integer of five digits is two groups",
			value: "12345",
			want:  7,
		},
		{
			name:  "integer and fraction digits group on each side of the point",
			value: "12345.6789",
			want:  9,
		},
		{
			name:  "a sign takes no space",
			value: "-12345.6789",
			want:  9,
		},
		{
			name:  "leading integer zeros and trailing fraction zeros take no space",
			value: "+0012.5000",
			want:  7,
		},
		{
			name:  "a fraction alone is its groups",
			value: "0.12345",
			want:  7,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NumericBinaryBytes(tc.value))
		})
	}
}
