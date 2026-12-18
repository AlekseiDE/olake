package driver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
)

// Kafka streams only through CDC, so a backfill fails as an unsupported feature instead of reading nothing.
func TestKafkaGetOrSplitChunks(t *testing.T) {
	testCases := []struct {
		name string
		want errs.Category
	}{
		{
			name: "a topic has no chunks to backfill",
			want: errs.UnsupportedFeature,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			chunks, err := (&Kafka{}).GetOrSplitChunks(t.Context(), nil, types.NewStream("events", "topics", nil).Wrap(0))
			require.Nil(t, chunks)
			require.Equal(t, tc.want, errs.From(err).Category)
		})
	}
}

func TestKafkaChunkIterator(t *testing.T) {
	testCases := []struct {
		name string
		want errs.Category
	}{
		{
			name: "a chunk of a topic cannot be read",
			want: errs.UnsupportedFeature,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := (&Kafka{}).ChunkIterator(t.Context(), types.NewStream("events", "topics", nil).Wrap(0), types.Chunk{},
				func(context.Context, map[string]any, int64) error {
					t.Error("a chunk of a topic read a record")
					return nil
				})
			require.Equal(t, tc.want, errs.From(err).Category)
		})
	}
}
