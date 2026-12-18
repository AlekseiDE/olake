package binlog

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/datazip-inc/olake/drivers/abstract"
	"github.com/datazip-inc/olake/types"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTruncateTables(t *testing.T) {
	tests := []struct {
		name  string
		query string
		want  []string // "schema.table" or ".table"
	}{
		{
			name:  "qualified truncate table",
			query: "TRUNCATE TABLE shop.catalog_items",
			want:  []string{"shop.catalog_items"},
		},
		{
			name:  "unqualified truncate without TABLE keyword",
			query: "TRUNCATE `catalog_items`",
			want:  []string{".catalog_items"},
		},
		{
			name:  "annotated with leading comments and backticks",
			query: "/* nightly job */ -- refresh\nTRUNCATE TABLE `shop`.`orders`",
			want:  []string{"shop.orders"},
		},
		{
			name:  "versioned comment wrapper",
			query: "/*!50700 TRUNCATE TABLE shop.orders */",
			want:  []string{"shop.orders"},
		},
		{
			name:  "mariadb SET STATEMENT prefix",
			query: "SET STATEMENT max_statement_time=60 FOR TRUNCATE TABLE shop.orders",
			want:  []string{"shop.orders"},
		},
		{
			name:  "non-truncate statements are ignored",
			query: "BEGIN",
			want:  nil,
		},
		{
			name:  "alter table is ignored",
			query: "ALTER TABLE shop.orders ADD COLUMN x INT",
			want:  nil,
		},
		{
			name:  "delete from is ignored",
			query: "DELETE FROM shop.orders",
			want:  nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tables := parseTruncateTables(tt.query)
			if tt.want == nil {
				assert.Empty(t, tables)
				return
			}
			require.Len(t, tables, len(tt.want))
			for i, tbl := range tables {
				assert.Equal(t, tt.want[i], tbl.Schema.O+"."+tbl.Name.O)
			}
		})
	}
}

func TestChangeFilter_FilterQueryEvent(t *testing.T) {
	stream := types.NewStream("catalog_items", "shop", nil).Wrap(0)
	pos := mysql.Position{Name: "mysql-bin.000042", Pos: 12345}
	headerTS := uint32(1700000000)

	t.Run("emits truncate change for matching qualified table", func(t *testing.T) {
		f := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
		gtidTS := time.Date(2026, 12, 17, 4, 30, 0, 123456000, time.UTC)
		f.lastGTIDEvent = gtidTS

		var got []abstract.CDCChange
		qe := &replication.QueryEvent{
			Schema: []byte("other_db"),
			Query:  []byte("TRUNCATE TABLE `shop`.`catalog_items`"),
		}
		ev := &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: headerTS}, Event: qe}

		matched, err := f.FilterQueryEvent(context.Background(), qe, ev, pos, func(_ context.Context, c abstract.CDCChange) error {
			got = append(got, c)
			return nil
		})
		require.NoError(t, err)
		assert.True(t, matched)
		require.Len(t, got, 1)
		assert.Equal(t, "truncate", got[0].Kind)
		assert.Equal(t, stream.ID(), got[0].Stream.ID())
		assert.Equal(t, gtidTS, got[0].Timestamp)
		assert.Empty(t, got[0].Data)
		assert.Equal(t, pos.Name, got[0].ExtraColumns[CDCBinlogFileName])
		assert.Equal(t, pos.Pos, got[0].ExtraColumns[CDCBinlogFilePos])
	})

	t.Run("uses QueryEvent default schema for unqualified TRUNCATE and falls back to header timestamp", func(t *testing.T) {
		f := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
		var got []abstract.CDCChange
		qe := &replication.QueryEvent{
			Schema: []byte("shop"),
			Query:  []byte("TRUNCATE catalog_items"),
		}
		ev := &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: headerTS}, Event: qe}

		matched, err := f.FilterQueryEvent(context.Background(), qe, ev, pos, func(_ context.Context, c abstract.CDCChange) error {
			got = append(got, c)
			return nil
		})
		require.NoError(t, err)
		assert.True(t, matched)
		require.Len(t, got, 1)
		assert.Equal(t, time.Unix(int64(headerTS), 0), got[0].Timestamp)
	})

	t.Run("matches case-insensitively when foldCase is enabled", func(t *testing.T) {
		f := NewChangeFilter(nil, Binlog{}, true, identityConverter, stream)
		var got []abstract.CDCChange
		qe := &replication.QueryEvent{
			Schema: []byte("SHOP"),
			Query:  []byte("TRUNCATE TABLE CATALOG_ITEMS"),
		}
		ev := &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: headerTS}, Event: qe}

		matched, err := f.FilterQueryEvent(context.Background(), qe, ev, pos, func(_ context.Context, c abstract.CDCChange) error {
			got = append(got, c)
			return nil
		})
		require.NoError(t, err)
		assert.True(t, matched)
		require.Len(t, got, 1)
		assert.Equal(t, "truncate", got[0].Kind)
	})

	t.Run("ignores TRUNCATE on unsynced table and non-TRUNCATE QueryEvents", func(t *testing.T) {
		f := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
		for _, q := range []string{"TRUNCATE TABLE shop.other_table", "BEGIN", "COMMIT", "ALTER TABLE catalog_items ADD COLUMN x INT"} {
			qe := &replication.QueryEvent{Schema: []byte("shop"), Query: []byte(q)}
			ev := &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: headerTS}, Event: qe}
			called := false
			matched, err := f.FilterQueryEvent(context.Background(), qe, ev, pos, func(_ context.Context, _ abstract.CDCChange) error {
				called = true
				return nil
			})
			require.NoError(t, err)
			assert.False(t, matched, "query %q should not match", q)
			assert.False(t, called, "query %q should not invoke callback", q)
		}
	})

	t.Run("propagates callback error", func(t *testing.T) {
		f := NewChangeFilter(nil, Binlog{}, false, identityConverter, stream)
		wantErr := errors.New("writer down")
		qe := &replication.QueryEvent{Schema: []byte("shop"), Query: []byte("TRUNCATE TABLE catalog_items")}
		ev := &replication.BinlogEvent{Header: &replication.EventHeader{Timestamp: headerTS}, Event: qe}

		matched, err := f.FilterQueryEvent(context.Background(), qe, ev, pos, func(_ context.Context, _ abstract.CDCChange) error {
			return wantErr
		})
		assert.True(t, matched)
		assert.ErrorIs(t, err, wantErr)
	})
}
