package objstorage

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReaderAtReadAt(t *testing.T) {
	testCases := []struct {
		name string
		key  string
		// size is the object's size the reader was given; the object holds the ten digits.
		size    int64
		offset  int64
		length  int
		want    string
		wantErr error
		// wantErrText is a failure that is not one of io's.
		wantErrText string
	}{
		{
			name:   "reads the bytes inside the object",
			key:    "digits.txt",
			size:   10,
			offset: 2,
			length: 3,
			want:   "234",
		},
		{
			name:    "a read past the end returns the bytes left and EOF",
			key:     "digits.txt",
			size:    10,
			offset:  7,
			length:  5,
			want:    "789",
			wantErr: io.EOF,
		},
		{
			name:    "a read at the end is EOF",
			key:     "digits.txt",
			size:    10,
			offset:  10,
			length:  1,
			wantErr: io.EOF,
		},
		{
			name:        "a negative offset fails",
			key:         "digits.txt",
			size:        10,
			offset:      -1,
			length:      1,
			wantErrText: "invalid offset",
		},
		{
			name:        "a missing object fails",
			key:         "missing.txt",
			size:        10,
			length:      1,
			wantErrText: "failed to read range",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			store, folder, _ := minioStore(t, map[string]string{"digits.txt": "0123456789"}, nil)
			reader := NewReaderAt(t.Context(), store.(RangeOpener), folder+tc.key, tc.size)

			buf := make([]byte, tc.length)
			n, err := reader.ReadAt(buf, tc.offset)
			if tc.wantErrText != "" {
				require.ErrorContains(t, err, tc.wantErrText)
				return
			}
			require.Equal(t, tc.wantErr, err)
			require.Equal(t, tc.want, string(buf[:n]))
		})
	}
}
