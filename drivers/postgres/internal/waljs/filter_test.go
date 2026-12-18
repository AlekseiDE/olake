package waljs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
)

var (
	errUnconvertible = errors.New("value has no destination type")
	errUnwritable    = errors.New("destination rejected the change")
)

// convertLikeDriver reports a null as the driver's converter does, and rejects one value a column type cannot hold.
func convertLikeDriver(value any, _ string) (any, error) {
	if value == nil {
		return nil, typeutils.ErrNullValue
	}
	if value == "unconvertible" {
		return nil, errUnconvertible
	}
	return value, nil
}

func TestChangeFilterFilterWalJsChange(t *testing.T) {
	users := types.NewStream("users", "public", nil).Wrap(0)
	committedAt := time.Date(2024, 1, 2, 3, 4, 5, 123456000, time.UTC)
	testCases := []struct {
		name        string
		message     string
		callbackErr error
		wantLSN     pglogrepl.LSN
		wantRows    int
		want        []abstract.CDCChange
		wantErr     string
	}{
		{
			name: "emits an insert with its columns and the next lsn",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"insert","schema":"public","table":"users","columnnames":["id","name"],"columntypes":["integer","text"],"columnvalues":[1,"alice"]}]}`,
			wantLSN:  0x16B3780,
			wantRows: 1,
			want: []abstract.CDCChange{
				{
					Stream:       users,
					Timestamp:    committedAt,
					Kind:         "insert",
					Data:         map[string]any{"id": float64(1), "name": "alice"},
					ExtraColumns: map[string]any{CDCLSN: "0/16B3780"},
				},
			},
		},
		{
			name: "keeps a null value as nil",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"update","schema":"public","table":"users","columnnames":["id","name"],"columntypes":["integer","text"],"columnvalues":[1,null]}]}`,
			wantLSN:  0x16B3780,
			wantRows: 1,
			want: []abstract.CDCChange{
				{
					Stream:       users,
					Timestamp:    committedAt,
					Kind:         "update",
					Data:         map[string]any{"id": float64(1), "name": nil},
					ExtraColumns: map[string]any{CDCLSN: "0/16B3780"},
				},
			},
		},
		{
			name: "emits a delete with the key of the old row",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"delete","schema":"public","table":"users","oldkeys":{"keynames":["id"],"keytypes":["integer"],"keyvalues":[1]}}]}`,
			wantLSN:  0x16B3780,
			wantRows: 1,
			want: []abstract.CDCChange{
				{
					Stream:       users,
					Timestamp:    committedAt,
					Kind:         "delete",
					Data:         map[string]any{"id": float64(1)},
					ExtraColumns: map[string]any{CDCLSN: "0/16B3780"},
				},
			},
		},
		{
			name: "skips a change to a table it was not given",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"insert","schema":"public","table":"orders","columnnames":["id"],"columntypes":["integer"],"columnvalues":[1]}]}`,
			wantLSN:  0x16B3780,
			wantRows: 0,
		},
		{
			name:     "a transaction without changes still moves to the next lsn",
			message:  `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[]}`,
			wantLSN:  0x16B3780,
			wantRows: 0,
		},
		{
			name:    "fails on a message that is not json",
			message: `not json`,
			wantErr: "failed to parse change received from wal logs",
		},
		{
			name:    "fails on a next lsn it cannot parse",
			message: `{"nextlsn":"not-an-lsn","timestamp":"2024-01-02 03:04:05.123456+00","change":[]}`,
			wantErr: "failed to parse received lsn",
		},
		{
			name: "fails on a value the converter rejects",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"insert","schema":"public","table":"users","columnnames":["id","name"],"columntypes":["integer","text"],"columnvalues":[1,"unconvertible"]}]}`,
			wantErr: errUnconvertible.Error(),
		},
		{
			name: "fails when the change cannot be written",
			message: `{"nextlsn":"0/16B3780","timestamp":"2024-01-02 03:04:05.123456+00","change":[
				{"kind":"insert","schema":"public","table":"users","columnnames":["id","name"],"columntypes":["integer","text"],"columnvalues":[1,"alice"]}]}`,
			callbackErr: errUnwritable,
			wantErr:     errUnwritable.Error(),
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var got []abstract.CDCChange
			lsn, rows, err := NewChangeFilter(convertLikeDriver, users).FilterWalJsChange(t.Context(), []byte(tc.message),
				func(_ context.Context, change abstract.CDCChange) error {
					change.Timestamp = change.Timestamp.UTC()
					got = append(got, change)
					return tc.callbackErr
				})
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantLSN, *lsn)
			assert.Equal(t, tc.wantRows, rows)
			assert.Equal(t, tc.want, got)
		})
	}
}
