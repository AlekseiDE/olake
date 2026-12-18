package destination

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteFailure(t *testing.T) {
	encodeErr := errors.New("cannot encode decimal(38,9)")
	testCases := []struct {
		name    string
		err     error
		wantNil bool
	}{
		{
			name: "marks the error and keeps its message and cause",
			err:  encodeErr,
		},
		{
			name:    "nil stays nil",
			err:     nil,
			wantNil: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			marked := WriteFailure(tc.err)

			if tc.wantNil {
				assert.NoError(t, marked)
				return
			}
			require.Error(t, marked)
			assert.Equal(t, tc.err.Error(), marked.Error())
			assert.ErrorIs(t, marked, tc.err)
			assert.True(t, IsWriteFailure(marked))
		})
	}
}

func TestIsWriteFailure(t *testing.T) {
	encodeErr := errors.New("cannot encode decimal(38,9)")
	testCases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "a marked error",
			err:  WriteFailure(encodeErr),
			want: true,
		},
		{
			name: "a marked error its caller wrapped",
			err:  fmt.Errorf("failed to flush batch: %w", WriteFailure(encodeErr)),
			want: true,
		},
		{
			name: "an unmarked error",
			err:  encodeErr,
			want: false,
		},
		{
			name: "nil",
			err:  nil,
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, IsWriteFailure(tc.err))
		})
	}
}
