package driver

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/types"
)

func TestKafkaStreamIncrementalChanges(t *testing.T) {
	testCases := []struct {
		name string
	}{
		{
			name: "reads nothing, as a topic has no cursor to read past",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var got []map[string]any
			err := (&Kafka{}).StreamIncrementalChanges(t.Context(), types.NewStream("orders", "topics", nil).Wrap(0), func(_ context.Context, record map[string]any, _ int64) error {
				got = append(got, record)
				return nil
			})
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
}

func TestKafkaFetchMaxCursorValues(t *testing.T) {
	testCases := []struct {
		name string
	}{
		{
			name: "has no cursor values, as a topic has no cursor",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			primary, secondary, err := (&Kafka{}).FetchMaxCursorValues(t.Context(), types.NewStream("orders", "topics", nil).Wrap(0))
			require.NoError(t, err)
			require.Nil(t, primary)
			require.Nil(t, secondary)
		})
	}
}
