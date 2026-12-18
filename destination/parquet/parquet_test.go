package parquet

import (
	"context"
	"fmt"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/parquet/azure"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/typeutils"
	pqgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

// ---- scaffolding -----------------------------------------------------------

func newStream(normalized bool, partitionRegex string, cols map[string]types.DataType) *types.ConfiguredStream {
	st := types.NewStream("users", "public", nil)
	for name, dt := range cols {
		st.UpsertField(name, dt, true, false)
	}
	return &types.ConfiguredStream{
		StreamMetadata: types.StreamMetadata{Normalization: &normalized, PartitionRegex: partitionRegex},
		Stream:         st,
	}
}

// newParquet builds a local-mode Parquet writer rooted at dir and runs Setup. When
// maxBytes > 0 it overrides the resolved roll threshold (in bytes) for deterministic
// rolling; when rollCheckInterval > 0 it overrides how often the on-disk size is checked
// (each check flushes a row group, so keep it well above 1 to avoid per-row row groups).
func newParquet(t *testing.T, dir string, stream *types.ConfiguredStream, maxBytes int64, rollCheckInterval int) *Parquet {
	t.Helper()
	p := &Parquet{}
	p.GetConfigRef() // initializes p.config
	p.config.Path = dir
	if _, _, err := p.Setup(context.Background(), stream, nil, &destination.Options{ThreadID: "test"}); err != nil {
		t.Fatalf("Setup: %v", err)
	}
	if maxBytes > 0 {
		p.maxFileBytes = maxBytes
	}
	if rollCheckInterval > 0 {
		p.checkIntervalForRoll = rollCheckInterval
	}
	return p
}

// writeBatch drives the writer the way WriterThread does: flatten, evolve, then write.
func writeBatch(t *testing.T, p *Parquet, records []types.RawRecord) {
	t.Helper()
	ctx := context.Background()
	evolution, buf, _, err := p.FlattenAndCleanData(ctx, records)
	if err != nil {
		t.Fatalf("FlattenAndCleanData: %v", err)
	}
	if evolution {
		if _, err := p.EvolveSchema(ctx, nil, nil); err != nil {
			t.Fatalf("EvolveSchema: %v", err)
		}
	}
	if err := p.Write(ctx, buf); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

func rec(id int64, extra map[string]any) types.RawRecord {
	data := map[string]any{"id": id, "name": fmt.Sprintf("name-%d-padding-payload-to-grow-rows", id)}
	maps.Copy(data, extra)
	return types.RawRecord{
		Data: data,
		OlakeColumns: map[string]any{
			constants.OlakeID:        fmt.Sprintf("oid-%d", id),
			constants.OlakeTimestamp: time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC),
			constants.OpType:         "i",
		},
	}
}

func recs(n int, extra func(i int) map[string]any) []types.RawRecord {
	out := make([]types.RawRecord, n)
	for i := range out {
		var e map[string]any
		if extra != nil {
			e = extra(i)
		}
		out[i] = rec(int64(i), e)
	}
	return out
}

// ---- parquet read helpers --------------------------------------------------

func parquetFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	if err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(path) == "."+constants.ParquetFileExt {
			out = append(out, path)
		}
		return nil
	}); err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return out
}

func parquetNumRows(t *testing.T, path string) int64 {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	pf, err := pqgo.OpenFile(f, info.Size())
	if err != nil {
		t.Fatalf("open parquet %s: %v", path, err)
	}
	return pf.NumRows()
}

func totalRows(t *testing.T, files []string) int64 {
	t.Helper()
	var total int64
	for _, f := range files {
		total += parquetNumRows(t, f)
	}
	return total
}

// ---- tests -----------------------------------------------------------------

// Rolling on a tiny threshold must produce several files whose rows sum to the input,
// for both the denormalized and normalized write paths.
func TestRollsIntoMultipleFiles(t *testing.T) {
	const batches, perBatch = 3, 2000
	for _, tc := range []struct {
		name       string
		normalized bool
	}{
		{"denormalized", false},
		{"normalized", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			stream := newStream(tc.normalized, "", map[string]types.DataType{"id": types.Int64, "name": types.String})
			p := newParquet(t, dir, stream, 64*1024, 0) // 64KB rolling

			for range batches {
				writeBatch(t, p, recs(perBatch, nil))
			}
			if err := p.Close(context.Background(), nil); err != nil {
				t.Fatalf("Close: %v", err)
			}

			files := parquetFiles(t, dir)
			if len(files) < 2 {
				t.Fatalf("expected rolling into multiple files, got %d: %v", len(files), files)
			}

			if got, want := totalRows(t, files), int64(batches*perBatch); got != want {
				t.Fatalf("row count mismatch: got %d want %d across %d files", got, want, len(files))
			}
		})
	}
}

// Under the default (large) threshold a partition stays in a single file.
func TestNoRollSingleFile(t *testing.T) {
	dir := t.TempDir()
	stream := newStream(false, "", map[string]types.DataType{"id": types.Int64, "name": types.String})
	p := newParquet(t, dir, stream, 0, 0) // keep the resolved default (512MB)

	writeBatch(t, p, recs(500, nil))
	if err := p.Close(context.Background(), nil); err != nil {
		t.Fatalf("Close: %v", err)
	}

	files := parquetFiles(t, dir)
	if len(files) != 1 {
		t.Fatalf("expected exactly one file, got %d: %v", len(files), files)
	}
	if got := totalRows(t, files); got != 500 {
		t.Fatalf("row count mismatch: got %d want 500", got)
	}
}

// Each partition rolls independently; files land under per-partition directories and
// the total row count is preserved.
func TestRollsPerPartition(t *testing.T) {
	dir := t.TempDir()
	stream := newStream(false, "{region, default_region, }", map[string]types.DataType{
		"id": types.Int64, "name": types.String, "region": types.String,
	})
	p := newParquet(t, dir, stream, 16*1024, 0) // 16KB rolling

	region := func(i int) map[string]any {
		if i%2 == 0 {
			return map[string]any{"region": "us"}
		}
		return map[string]any{"region": "eu"}
	}
	const batches, perBatch = 2, 3000
	for range batches {
		writeBatch(t, p, recs(perBatch, region))
	}
	if err := p.Close(context.Background(), nil); err != nil {
		t.Fatalf("Close: %v", err)
	}

	files := parquetFiles(t, dir)
	dirs := map[string]bool{}
	for _, f := range files {
		dirs[filepath.Base(filepath.Dir(f))] = true
	}
	if !dirs["us"] || !dirs["eu"] {
		t.Fatalf("expected us+eu partition dirs, got %v (files: %v)", dirs, files)
	}
	if got, want := totalRows(t, files), int64(batches*perBatch); got != want {
		t.Fatalf("row count mismatch: got %d want %d", got, want)
	}
}

// decimalRecords holds one record per text, its price column read as a decimal of dataType; an empty text is null.
func decimalRecords(t *testing.T, dataType types.DataType, texts ...string) []types.RawRecord {
	t.Helper()
	records := make([]types.RawRecord, len(texts))
	for i, text := range texts {
		var price any
		if text != "" {
			value, err := typeutils.ReformatDecimal(dataType, text)
			if err != nil {
				t.Fatalf("ReformatDecimal(%s): %v", text, err)
			}
			price = value
		}
		records[i] = rec(int64(i), map[string]any{"price": price})
	}
	return records
}

// integers is the text of each integer from from up to to.
func integers(from, to int) []string {
	texts := make([]string, 0, to-from)
	for i := from; i < to; i++ {
		texts = append(texts, strconv.Itoa(i))
	}
	return texts
}

// twosComplement reads big-endian two's complement bytes as an integer.
func twosComplement(b []byte) *big.Int {
	n := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		n.Sub(n, new(big.Int).SetBytes(append([]byte{1}, make([]byte, len(b))...)))
	}
	return n
}

// boundOf is the unscaled integer a statistics or column index bound holds: little-endian for INT32 and
// INT64, big-endian for fixed bytes.
func boundOf(bound []byte, kind pqgo.Kind) *big.Int {
	if kind != pqgo.FixedLenByteArray {
		bound = slices.Clone(bound)
		slices.Reverse(bound)
	}
	return twosComplement(bound)
}

// valueText is the unscaled integer a reader such as spark decodes from a decimal value, "" for null.
func valueText(value pqgo.Value) string {
	switch {
	case value.IsNull():
		return ""
	case value.Kind() == pqgo.FixedLenByteArray:
		return twosComplement(value.ByteArray()).String()
	default:
		return value.String()
	}
}

func openParquet(t *testing.T, path string) *pqgo.File {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	info, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	pf, err := pqgo.OpenFile(f, info.Size())
	if err != nil {
		t.Fatal(err)
	}
	return pf
}

// TestWrite reads back the parquet column type, the values a reader such as spark decodes, and the bounds
// readers skip data by: each file's column statistics and the per page bounds of its column index.
func TestWrite(t *testing.T) {
	testCases := []struct {
		name     string
		dataType types.DataType
		texts    []string
		perFile  int
		node     pqgo.Node
		want     []string
		bounds   []string
		pages    int
		// partitionRegex lays out one record per extra entry; a case without node checks that layout.
		partitionRegex string
		extra          []map[string]any
		// blockedPath runs the writer's path through a regular file; bucket stages the files for MinIO.
		blockedPath bool
		bucket      bool
		// wantPartitions are the folders below the table that hold the files.
		wantPartitions []string
		wantErr        string
	}{
		{
			name:     "decimal up to 9 digits is an int32",
			dataType: types.DecimalOf(9, 2),
			texts:    []string{"-1234567.89"},
			node:     pqgo.Decimal(2, 9, pqgo.Int32Type),
			want:     []string{"-123456789"},
			bounds:   []string{"-123456789 -123456789"},
		},
		{
			name:     "decimal up to 18 digits is an int64",
			dataType: types.DecimalOf(18, 4),
			texts:    []string{"12345678901234.5678"},
			node:     pqgo.Decimal(4, 18, pqgo.Int64Type),
			want:     []string{"123456789012345678"},
			bounds:   []string{"123456789012345678 123456789012345678"},
		},
		{
			name:     "an int64 decimal bounds a negative below a positive",
			dataType: types.DecimalOf(18, 4),
			texts:    []string{"2.0000", "-1.0000"},
			node:     pqgo.Decimal(4, 18, pqgo.Int64Type),
			want:     []string{"20000", "-10000"},
			bounds:   []string{"-10000 20000"},
		},
		{
			name:     "decimal past 18 digits is the fewest fixed bytes that hold it",
			dataType: types.DecimalOf(20, 2),
			texts:    []string{"-123456789012345678.90"},
			node:     pqgo.Decimal(2, 20, pqgo.FixedLenByteArrayType(9)),
			want:     []string{"-12345678901234567890"},
			bounds:   []string{"-12345678901234567890 -12345678901234567890"},
		},
		{
			name:     "the widest decimal is 16 fixed bytes",
			dataType: types.DecimalOf(38, 10),
			texts:    []string{"-1234567890123456789012345678.0123456789"},
			node:     pqgo.Decimal(10, 38, pqgo.FixedLenByteArrayType(16)),
			want:     []string{"-12345678901234567890123456780123456789"},
			bounds:   []string{"-12345678901234567890123456780123456789 -12345678901234567890123456780123456789"},
		},
		{
			// parquet-go v0.29.0 orders the bytes unsigned, which bounds this as 1.50 to -3.00
			name:     "fixed bytes bound a negative below a positive",
			dataType: types.DecimalOf(20, 2),
			texts:    []string{"5.00", "-3.00", "1.50"},
			node:     pqgo.Decimal(2, 20, pqgo.FixedLenByteArrayType(9)),
			want:     []string{"500", "-300", "150"},
			bounds:   []string{"-300 500"},
		},
		{
			name:     "fixed bytes bound both ends of the widest range",
			dataType: types.DecimalOf(38, 0),
			texts:    []string{"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999", "0", "-1", "1"},
			node:     pqgo.Decimal(0, 38, pqgo.FixedLenByteArrayType(16)),
			want:     []string{"99999999999999999999999999999999999999", "-99999999999999999999999999999999999999", "0", "-1", "1"},
			bounds:   []string{"-99999999999999999999999999999999999999 99999999999999999999999999999999999999"},
		},
		{
			name:     "fixed bytes bound the smallest fractions by sign",
			dataType: types.DecimalOf(25, 5),
			texts:    []string{"-0.00001", "0.00001", "-99999999999999999999.99999"},
			node:     pqgo.Decimal(5, 25, pqgo.FixedLenByteArrayType(11)),
			want:     []string{"-1", "1", "-9999999999999999999999999"},
			bounds:   []string{"-9999999999999999999999999 1"},
		},
		{
			name:     "each file bounds its own decimals",
			dataType: types.DecimalOf(20, 0),
			texts:    []string{"7", "-7", "100", "-100"},
			perFile:  2,
			node:     pqgo.Decimal(0, 20, pqgo.FixedLenByteArrayType(9)),
			want:     []string{"7", "-7", "100", "-100"},
			bounds:   []string{"-7 7", "-100 100"},
		},
		{
			// parquet-go v0.29.0 leaves a null page out of a fixed bytes column index, misaligning its lists
			name:     "a file of null decimals has no bounds and a column index entry for its page",
			dataType: types.DecimalOf(20, 0),
			texts:    []string{"5", "-3", "", ""},
			perFile:  2,
			node:     pqgo.Decimal(0, 20, pqgo.FixedLenByteArrayType(9)),
			want:     []string{"5", "-3", "", ""},
			bounds:   []string{"-3 5", ""},
		},
		{
			// the column statistics merge the bounds of pages holding only negatives, only positives, and both
			name:     "pages merge their fixed bytes bounds by sign",
			dataType: types.DecimalOf(20, 0),
			texts:    integers(-50000, 50000),
			node:     pqgo.Decimal(0, 20, pqgo.FixedLenByteArrayType(9)),
			want:     integers(-50000, 50000),
			bounds:   []string{"-50000 49999"},
			pages:    2,
		},
		{
			name:           "lays files out by the year, month, day, hour and ISO week of a timestamp",
			partitionRegex: "/{created_at, , YYYY}/{created_at, , MM}/{created_at, , DD}/{created_at, , HH}/{created_at, , WW}",
			extra:          []map[string]any{{"created_at": time.Date(2024, 3, 5, 7, 8, 9, 0, time.UTC)}},
			wantPartitions: []string{"2024/03/05/07/10"},
		},
		{
			name:           "lays files out by the time the record was synced",
			partitionRegex: "/{now(), , DD}",
			extra:          []map[string]any{nil},
			wantPartitions: []string{"02"},
		},
		{
			name:           "a value that is no timestamp keeps its text",
			partitionRegex: "/{name, , YYYY}",
			extra:          []map[string]any{nil},
			wantPartitions: []string{"name-0-padding-payload-to-grow-rows"},
		},
		{
			name:           "a record without the column goes to the column's default folder",
			partitionRegex: "/{region, , }",
			extra:          []map[string]any{nil},
			wantPartitions: []string{"default_region"},
		},
		{
			name:           "a placeholder without a fallback and a granularity writes to the table's folder",
			partitionRegex: "{id}",
			extra:          []map[string]any{nil},
			wantPartitions: []string{"."},
		},
		{
			name:        "a writer whose folder runs through a file fails",
			extra:       []map[string]any{nil},
			blockedPath: true,
			wantErr:     "failed to create directories",
		},
		{
			name:        "a writer whose staging folder runs through a file fails",
			extra:       []map[string]any{nil},
			blockedPath: true,
			bucket:      true,
			wantErr:     "failed to create parquet temp path",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.node == nil {
				for _, normalized := range []bool{true, false} {
					writePartitions(t, t.TempDir(), normalized, tc.partitionRegex, tc.extra, tc.blockedPath, tc.bucket, tc.wantPartitions, tc.wantErr)
				}
				return
			}
			var maxBytes int64
			if tc.perFile > 0 {
				maxBytes = 1 // roll the file at every check, so each holds perFile records
			}
			p := newParquet(t, dir, newStream(true, "", map[string]types.DataType{"id": types.Int64, "name": types.String, "price": tc.dataType}), maxBytes, tc.perFile)
			writeBatch(t, p, decimalRecords(t, tc.dataType, tc.texts...))
			if err := p.Close(context.Background(), nil); err != nil {
				t.Fatalf("Close: %v", err)
			}

			got := make([]string, len(tc.texts))
			var bounds []string
			for _, path := range parquetFiles(t, dir) {
				pf := openParquet(t, path)
				price, found := pf.Schema().Lookup("price")
				if !found {
					t.Fatal("price column missing from the file")
				}
				id, _ := pf.Schema().Lookup("id")
				if !pqgo.EqualNodes(pqgo.Optional(tc.node), price.Node) {
					t.Errorf("node %v, want %v", price.Node, tc.node)
				}
				kind := price.Node.Type().Kind()
				for i, rowGroup := range pf.RowGroups() {
					rows, buffer := rowGroup.Rows(), make([]pqgo.Row, 256)
					for {
						n, err := rows.ReadRows(buffer)
						for _, row := range buffer[:n] {
							got[row[id.ColumnIndex].Int64()] = valueText(row[price.ColumnIndex])
						}
						if err != nil {
							break
						}
					}
					rows.Close()

					fileBounds := ""
					if stats := pf.Metadata().RowGroups[i].Columns[price.ColumnIndex].MetaData.Statistics; stats.MinValue != nil {
						fileBounds = boundOf(stats.MinValue, kind).String() + " " + boundOf(stats.MaxValue, kind).String()
					}
					bounds = append(bounds, fileBounds)

					index := pf.ColumnIndexes()[i*len(pf.Metadata().RowGroups[i].Columns)+price.ColumnIndex]
					if len(index.MinValues) != len(index.NullPages) || len(index.MaxValues) != len(index.NullPages) {
						t.Fatalf("column index of %d pages holds %d mins and %d maxes", len(index.NullPages), len(index.MinValues), len(index.MaxValues))
					}
					if len(index.NullPages) < tc.pages {
						t.Errorf("column of %d pages, want at least %d", len(index.NullPages), tc.pages)
					}
					var lowest, highest *big.Int
					for page, null := range index.NullPages {
						if null {
							continue
						}
						low, high := boundOf(index.MinValues[page], kind), boundOf(index.MaxValues[page], kind)
						if low.Cmp(high) > 0 {
							t.Errorf("page %d bounded from %s down to %s", page, low, high)
						}
						if lowest == nil || low.Cmp(lowest) < 0 {
							lowest = low
						}
						if highest == nil || high.Cmp(highest) > 0 {
							highest = high
						}
					}
					if lowest != nil && lowest.String()+" "+highest.String() != fileBounds {
						t.Errorf("pages bound %s %s, statistics %q", lowest, highest, fileBounds)
					}
				}
			}

			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("record %d read back %q, want %q", i, got[i], tc.want[i])
				}
			}
			slices.Sort(bounds)
			if want := slices.Sorted(slices.Values(tc.bounds)); !slices.Equal(bounds, want) {
				t.Errorf("file bounds %q, want %q", bounds, want)
			}
		})
	}
}

// writePartitions writes one insert per extra entry through a writer laid out by partitionRegex, and checks the
// folders below the table holding the files and the op type in them, or the failure.
func writePartitions(t *testing.T, dir string, normalized bool, partitionRegex string, extra []map[string]any, blockedPath, bucket bool, wantPartitions []string, wantErr string) {
	t.Helper()
	config := &Config{}
	if bucket {
		config = s3Config(destinationtest.NewS3Bucket(t))
	}
	config.Path = dir
	if blockedPath {
		blocker := filepath.Join(dir, "blocker")
		require.NoError(t, os.WriteFile(blocker, nil, 0o600))
		config.Path = filepath.Join(blocker, "out")
	}
	stream := newStream(normalized, partitionRegex, map[string]types.DataType{"id": types.Int64, "name": types.String, "created_at": types.Timestamp})
	stream.StreamMetadata.DestinationDatabase = "public"
	p := &Parquet{config: config}
	_, _, err := p.Setup(t.Context(), stream, nil, &destination.Options{ThreadID: "test"})
	require.NoError(t, err)
	records := make([]types.RawRecord, 0, len(extra))
	for idx, values := range extra {
		records = append(records, rec(int64(idx), values))
	}
	evolution, flattened, _, err := p.FlattenAndCleanData(t.Context(), records)
	require.NoError(t, err)
	if evolution {
		_, err := p.EvolveSchema(t.Context(), nil, nil)
		require.NoError(t, err)
	}

	err = p.Write(t.Context(), flattened)
	if wantErr != "" {
		require.ErrorContains(t, err, wantErr)
		return
	}
	require.NoError(t, err)
	require.NoError(t, p.Close(t.Context(), nil))
	table := filepath.Join(dir, "public", "users")
	var partitions []string
	for _, file := range parquetFiles(t, table) {
		partition, err := filepath.Rel(table, filepath.Dir(file))
		require.NoError(t, err)
		partitions = append(partitions, filepath.ToSlash(partition))
		rows, err := pqgo.ReadFile[any](file)
		require.NoError(t, err)
		for _, row := range rows {
			require.Equal(t, "c", row.(map[string]any)[constants.OpType], "an insert reads as c")
		}
	}
	require.ElementsMatch(t, wantPartitions, partitions)
}

// TestWriteDateAndDateTime reads back the parquet column type and the value stored: a date's days from
// 1970 and a wall-clock timestamp's micros without zone, whatever zone the value was read in.
func TestWriteDateAndDateTime(t *testing.T) {
	ist := time.FixedZone("IST", 19800)
	dateTime := pqgo.TimestampAdjusted(pqgo.Microsecond, false)
	testCases := []struct {
		name     string
		dataType types.DataType
		value    any
		node     pqgo.Node
		want     string
	}{
		{
			name:     "a date is its days from 1970",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)),
			node:     pqgo.Date(),
			want:     "19792",
		},
		{
			name:     "a date read in another zone keeps its calendar day",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(1969, 12, 31, 23, 0, 0, 0, ist)),
			node:     pqgo.Date(),
			want:     "-1",
		},
		{
			// outside the 1677-2262 span of a time.Duration from 1970
			name:     "the earliest mysql date",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)),
			node:     pqgo.Date(),
			want:     "-354285",
		},
		{
			name:     "the latest mysql date",
			dataType: types.Date,
			value:    typeutils.NewDate(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)),
			node:     pqgo.Date(),
			want:     "2932896",
		},
		{
			name:     "a timestamp without zone is its wall clock as micros",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(2024, 3, 10, 2, 30, 0, 123456000, time.UTC)),
			node:     dateTime,
			want:     "1710037800123456",
		},
		{
			name:     "a timestamp without zone read in another zone keeps its wall clock",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(1969, 12, 31, 23, 59, 59, 0, ist)),
			node:     dateTime,
			want:     "-1000000",
		},
		{
			name:     "the earliest mysql datetime",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)),
			node:     dateTime,
			want:     "-30610224000000000",
		},
		{
			name:     "the latest mysql datetime",
			dataType: types.DateTime,
			value:    typeutils.NewDateTime(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)),
			node:     dateTime,
			want:     "253402300799999999",
		},
		{
			// a catalog that keeps the timestamptz column of older state gets Date values from a newer sync
			name:     "a date into a timestamptz column is its midnight UTC",
			dataType: types.Timestamp,
			value:    typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC)),
			node:     pqgo.TimestampAdjusted(pqgo.Microsecond, true),
			want:     "1710028800000000",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := newParquet(t, dir, newStream(true, "", map[string]types.DataType{"id": types.Int64, "name": types.String, "at": tc.dataType}), 0, 0)
			writeBatch(t, p, []types.RawRecord{rec(0, map[string]any{"at": tc.value})})
			if err := p.Close(context.Background(), nil); err != nil {
				t.Fatalf("Close: %v", err)
			}

			files := parquetFiles(t, dir)
			if len(files) != 1 {
				t.Fatalf("got %d files, want 1", len(files))
			}
			pf := openParquet(t, files[0])
			at, found := pf.Schema().Lookup("at")
			if !found {
				t.Fatal("at column missing from the file")
			}
			if !pqgo.EqualNodes(pqgo.Optional(tc.node), at.Node) {
				t.Errorf("node %v, want %v", at.Node, tc.node)
			}
			rows, buffer := pf.RowGroups()[0].Rows(), make([]pqgo.Row, 1)
			defer rows.Close()
			if n, _ := rows.ReadRows(buffer); n != 1 {
				t.Fatalf("read %d rows, want 1", n)
			}
			if got := valueText(buffer[0][at.ColumnIndex]); got != tc.want {
				t.Errorf("stored %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFlattenAndCleanData checks when a decimal value evolves its column, after a first batch that
// adds the olake columns.
func TestFlattenAndCleanData(t *testing.T) {
	column := types.DecimalOf(10, 2)
	testCases := []struct {
		name      string
		valueType types.DataType
		text      string
		// empty sends an empty batch instead of the record of text.
		empty bool
		// filter is the stream's filter on the second batch, and wantKept counts the records it keeps;
		// legacyFilter is the filter text older catalogs hold.
		filter       *types.FilterConfig
		legacyFilter string
		evolution    bool
		want         types.DataType
		wantKept     int
		wantErr      string
	}{
		{
			name:      "a decimal of the column's type changes no schema",
			valueType: column,
			text:      "2.50",
			evolution: false,
			want:      column,
		},
		{
			name:      "a wider decimal widens the column",
			valueType: types.DecimalOf(12, 2),
			text:      "1234567890.12",
			evolution: true,
			want:      types.DecimalOf(12, 2),
		},
		{
			name:      "decimals of two scales meet at the decimal holding both",
			valueType: types.DecimalOf(10, 4),
			text:      "1.2345",
			evolution: true,
			want:      types.DecimalOf(12, 4),
		},
		{
			name:  "an empty batch changes nothing",
			empty: true,
			want:  column,
		},
		{
			name:      "the stream's filter drops the records it does not match",
			valueType: column,
			text:      "2.50",
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "price",
						Operator: ">",
						Value:    float64(5),
					},
				},
			},
			want: column,
		},
		{
			name:         "a filter that does not parse fails",
			valueType:    column,
			text:         "2.50",
			legacyFilter: "price >",
			wantErr:      "failed to parse stream filter",
		},
		{
			name:      "a filter on a column the stream does not have fails",
			valueType: column,
			text:      "2.50",
			filter: &types.FilterConfig{
				Conditions: []types.FilterCondition{
					{
						Column:   "region",
						Operator: ">",
						Value:    float64(5),
					},
				},
			},
			wantErr: "failed to filter records",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := newStream(true, "", map[string]types.DataType{"id": types.Int64, "name": types.String, "price": column})
			p := newParquet(t, t.TempDir(), stream, 0, 0)
			if _, _, _, err := p.FlattenAndCleanData(context.Background(), decimalRecords(t, column, "1.50")); err != nil {
				t.Fatalf("first batch: %v", err)
			}
			stream.StreamMetadata.FilterConfig = tc.filter
			stream.StreamMetadata.Filter = tc.legacyFilter
			p.options.ApplyFilter = tc.filter != nil || tc.legacyFilter != ""
			records := []types.RawRecord{}
			if !tc.empty {
				records = decimalRecords(t, tc.valueType, tc.text)
			}
			evolution, kept, _, err := p.FlattenAndCleanData(context.Background(), records)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("FlattenAndCleanData error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("FlattenAndCleanData: %v", err)
			}
			if tc.filter != nil && len(kept) != tc.wantKept {
				t.Fatalf("kept %d records, want %d", len(kept), tc.wantKept)
			}
			if evolution != tc.evolution || p.schema["price"].Type() != tc.want {
				t.Fatalf("evolution=%v type=%s, want evolution=%v type=%s", evolution, p.schema["price"].Type(), tc.evolution, tc.want)
			}
		})
	}
}

// TestWriteRejectsWrongFixedBinaryWidth writes a 16-byte value into a fixed_binary(8) column, which
// Write must reject with an error rather than let parquet-go panic.
func TestWriteRejectsWrongFixedBinaryWidth(t *testing.T) {
	stream := newStream(true, "", map[string]types.DataType{"id": types.Int64, "name": types.String, "code": types.FixedBinaryOf(8)})
	p := newParquet(t, t.TempDir(), stream, 0, 0)
	_, buf, _, err := p.FlattenAndCleanData(context.Background(), []types.RawRecord{rec(1, map[string]any{"code": make([]byte, 16)})})
	if err != nil {
		t.Fatalf("FlattenAndCleanData: %v", err)
	}
	want := "field[code]: fixed_binary(8) holds exactly 8 bytes, got 16"
	if err := p.Write(context.Background(), buf); err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("Write error = %v, want it to contain %q", err, want)
	}
}

// TestParquetGetPartitionedFilePath checks the directory each partition value renders to. Bytes
// render as escaped base64, the arrow writer's identity form, so a '/' in the encoding stays inside
// one directory.
func TestParquetGetPartitionedFilePath(t *testing.T) {
	testCases := []struct {
		name    string
		pattern string
		values  map[string]any
		want    string
	}{
		{
			name:    "bytes render as escaped base64",
			pattern: "/{pk, default, }",
			values:  map[string]any{"pk": []byte("k0000001")},
			want:    "azAwMDAwMDE%3D",
		},
		{
			name:    "a slash in the base64 stays in one directory",
			pattern: "/{pk, default, }",
			values:  map[string]any{"pk": []byte{0xff, 0xfe, 0xfb}},
			want:    "%2F%2F77",
		},
		{
			name:    "text renders as itself",
			pattern: "/{pk, default, }",
			values:  map[string]any{"pk": "k0000001"},
			want:    "k0000001",
		},
		{
			name:    "a missing value takes the default",
			pattern: "/{pk, default, }",
			values:  map[string]any{},
			want:    "default",
		},
		{
			name:    "a date renders as the timestamp older state wrote",
			pattern: "/{pk, default, }",
			values:  map[string]any{"pk": typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC))},
			want:    "2024-03-10 00:00:00 +0000 UTC",
		},
		{
			name:    "a date takes a granularity",
			pattern: "/{pk, default, DD}",
			values:  map[string]any{"pk": typeutils.NewDate(time.Date(2024, 3, 10, 0, 0, 0, 0, time.UTC))},
			want:    "10",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := newStream(false, tc.pattern, map[string]types.DataType{"pk": types.Binary})
			p := newParquet(t, t.TempDir(), stream, 0, 0)
			got := p.getPartitionedFilePath(tc.values, time.Unix(0, 0).UTC())
			if want := filepath.Join(p.basePath, tc.want); got != want {
				t.Fatalf("getPartitionedFilePath() = %q, want %q", got, want)
			}
		})
	}
}

// s3Config is a writer config for a MinIO bucket.
func s3Config(bucket *destinationtest.Bucket) *Config {
	return &Config{Bucket: bucket.Name, Region: "us-east-1", AccessKey: bucket.User, SecretKey: bucket.Key, S3Endpoint: bucket.Endpoint}
}

// azureConfig is a writer config for an Azurite container.
func azureConfig(container *destinationtest.Bucket) *Config {
	return &Config{
		StorageType:             storageTypeAzure,
		AzureAuthType:           azure.AuthSharedKey,
		AzureStorageAccountName: container.User,
		AzureStorageAccountKey:  container.Key,
		AzureContainerName:      container.Name,
		AzureEndpoint:           container.Endpoint,
	}
}

// tablesOf names the tables that files belong to, by their paths below the folder or bucket that holds the databases.
func tablesOf(paths []string) []string {
	tables := map[string]bool{}
	for _, path := range paths {
		tables[strings.Split(filepath.ToSlash(path), "/")[1]] = true
	}
	return slices.Sorted(maps.Keys(tables))
}

// tableStream is a normalized stream that writes to table in the public database.
func tableStream(table string) *types.ConfiguredStream {
	stream := newStream(true, "", map[string]types.DataType{"id": types.Int64, "name": types.String})
	stream.StreamMetadata.DestinationDatabase = "public"
	stream.StreamMetadata.DestinationTable = table
	return stream
}

// committedWriter is a writer that wrote one record to a table and closed with state before the writer under test.
type committedWriter struct {
	options *destination.Options
	state   any
}

// commit writes one record through a writer of its own and closes it with the writer's state.
func (w committedWriter) commit(t *testing.T, config *Config, stream *types.ConfiguredStream) {
	t.Helper()
	p := &Parquet{config: config}
	_, _, err := p.Setup(t.Context(), stream, nil, w.options)
	require.NoError(t, err)
	writeBatch(t, p, []types.RawRecord{rec(1, nil)})
	require.NoError(t, p.Close(t.Context(), w.state))
}

func TestParquetSetup(t *testing.T) {
	dedupInserts := true
	testCases := []struct {
		name          string
		bucket        bool
		normalization bool
		schema        any
		before        []committedWriter
		// planted are objects a crashed sync left in the table's folder of the bucket, keyed below it.
		planted map[string]string
		// configure changes the config after the earlier writers committed.
		configure   func(config *Config)
		options     *destination.Options
		wantColumns []string
		wantState   *types.MetadataState
		wantErr     string
	}{
		{
			name:          "reads a normalized stream's columns from its schema",
			normalization: true,
			options:       &destination.Options{ThreadID: "thread-1"},
			wantColumns:   []string{"id", "name"},
		},
		{
			name:          "takes the columns the pool already resolved",
			normalization: true,
			schema:        typeutils.Fields{"id": typeutils.NewField(types.Int64)},
			options:       &destination.Options{ThreadID: "thread-1"},
			wantColumns:   []string{"id"},
		},
		{
			name:          "a schema that is not columns fails",
			normalization: true,
			schema:        "id",
			options:       &destination.Options{ThreadID: "thread-1"},
			wantErr:       "failed to typecast schema",
		},
		{
			name:    "a stream without normalization has no columns",
			options: &destination.Options{ThreadID: "thread-1"},
		},
		{
			name:          "returns the full refresh chunks writers committed to the bucket",
			bucket:        true,
			normalization: true,
			before: []committedWriter{
				{
					options: &destination.Options{ThreadID: "chunk-1", Backfill: true},
				},
			},
			options:     &destination.Options{ThreadID: "chunk-2", Backfill: true},
			wantColumns: []string{"id", "name"},
			wantState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"chunk-1"},
				DedupInserts:            &dedupInserts,
			},
		},
		{
			name:          "returns the position a CDC writer committed to the bucket",
			bucket:        true,
			normalization: true,
			before: []committedWriter{
				{
					options: &destination.Options{ThreadID: "cdc-1"},
					state:   types.MetadataState{ID: "cdc-1", State: map[string]any{"lsn": "0/16B3748"}},
				},
			},
			options:     &destination.Options{ThreadID: "cdc-2"},
			wantColumns: []string{"id", "name"},
			wantState:   &types.MetadataState{ID: "cdc-1", State: map[string]any{"lsn": "0/16B3748"}},
		},
		{
			name:          "a bucket the keys cannot read fails",
			bucket:        true,
			normalization: true,
			configure: func(config *Config) {
				config.SecretKey = "wrong"
			},
			options: &destination.Options{ThreadID: "cdc-1"},
			wantErr: "SignatureDoesNotMatch",
		},
		{
			name:          "a backfill over a bucket the keys cannot read fails",
			bucket:        true,
			normalization: true,
			configure: func(config *Config) {
				config.SecretKey = "wrong"
			},
			options: &destination.Options{ThreadID: "chunk-1", Backfill: true},
			wantErr: "SignatureDoesNotMatch",
		},
		{
			name:          "a chunk's finish marker that is not JSON fails",
			bucket:        true,
			normalization: true,
			planted: map[string]string{
				"_olake_2pc/crashed-chunk/finish.json": "{",
			},
			options: &destination.Options{ThreadID: "chunk-2", Backfill: true},
			wantErr: "failed to unmarshal parquet 2pc backfill finish state",
		},
		{
			name:          "a chunk's finish marker without its thread fails",
			bucket:        true,
			normalization: true,
			planted: map[string]string{
				"_olake_2pc/crashed-chunk/finish.json": "{}",
			},
			options: &destination.Options{ThreadID: "chunk-2", Backfill: true},
			wantErr: "parquet 2pc backfill thread ID is missing from finish state",
		},
		{
			name:          "a change stream's finish marker without its state fails",
			bucket:        true,
			normalization: true,
			planted: map[string]string{
				"_olake_2pc/finish.json": "null",
			},
			options: &destination.Options{ThreadID: "cdc-1"},
			wantErr: "parquet 2pc metadata state is missing from shared staging",
		},
		{
			name:          "a table checkpoint that is not JSON fails",
			bucket:        true,
			normalization: true,
			planted: map[string]string{
				"metadata.json": "{",
			},
			options: &destination.Options{ThreadID: "cdc-1"},
			wantErr: "failed to unmarshal parquet 2pc metadata",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{Path: t.TempDir()}
			if tc.bucket {
				bucket := destinationtest.NewS3Bucket(t)
				config = s3Config(bucket)
				for key, body := range tc.planted {
					bucket.Put("public/users/"+key, []byte(body))
				}
			}
			stream := tableStream("users")
			stream.StreamMetadata.Normalization = &tc.normalization
			for _, writer := range tc.before {
				writer.commit(t, config, stream)
			}
			if tc.configure != nil {
				tc.configure(config)
			}

			schema, state, err := (&Parquet{config: config}).Setup(t.Context(), stream, tc.schema, tc.options)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.IsType(t, typeutils.Fields{}, schema)
			require.ElementsMatch(t, tc.wantColumns, slices.Collect(maps.Keys(schema.(typeutils.Fields))))
			require.Equal(t, tc.wantState, state)
		})
	}
}

func TestParquetDropStreams(t *testing.T) {
	testCases := []struct {
		name   string
		bucket bool
		// written are the tables a writer committed a record to before the drop.
		written []string
		dropped []string
		// configure changes the config after the writes; readOnly bars removing entries of the database's folder.
		configure func(config *Config)
		readOnly  bool
		want      []string
		wantErr   string
	}{
		{
			name:    "removes the dropped tables' files and keeps the others",
			written: []string{"orders", "users"},
			dropped: []string{"users"},
			want:    []string{"orders"},
		},
		{
			name:    "skips a table nothing was written to",
			written: []string{"users"},
			dropped: []string{"orders"},
			want:    []string{"users"},
		},
		{
			name:    "drops nothing when no table is selected",
			written: []string{"users"},
			want:    []string{"users"},
		},
		{
			name:    "removes the dropped tables' objects from the bucket and keeps the others",
			bucket:  true,
			written: []string{"orders", "users"},
			dropped: []string{"users"},
			want:    []string{"orders"},
		},
		{
			name:     "a table folder the writer may not remove fails",
			written:  []string{"users"},
			dropped:  []string{"users"},
			readOnly: true,
			wantErr:  "failed to clear local files",
		},
		{
			name:    "a bucket the keys cannot clear fails",
			bucket:  true,
			written: []string{"users"},
			dropped: []string{"users"},
			configure: func(config *Config) {
				config.SecretKey = "wrong"
			},
			wantErr: "failed to clear s3 files",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			config := &Config{Path: dir}
			var bucket *destinationtest.Bucket
			if tc.bucket {
				bucket = destinationtest.NewS3Bucket(t)
				config = s3Config(bucket)
			}
			for _, table := range tc.written {
				committedWriter{options: &destination.Options{ThreadID: table, Backfill: true}}.commit(t, config, tableStream(table))
			}
			streams := make([]types.StreamInterface, 0, len(tc.dropped))
			for _, table := range tc.dropped {
				streams = append(streams, tableStream(table))
			}
			if tc.configure != nil {
				tc.configure(config)
			}
			if tc.readOnly {
				folder := filepath.Join(dir, "public")
				require.NoError(t, os.Chmod(folder, 0o500))
				// TempDir's cleanup cannot remove what a folder it may not write to holds.
				t.Cleanup(func() { require.NoError(t, os.Chmod(folder, 0o700)) })
			}

			err := (&Parquet{config: config}).DropStreams(t.Context(), streams)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.bucket {
				require.Equal(t, tc.want, tablesOf(bucket.Keys("")))
				return
			}
			var files []string
			for _, file := range parquetFiles(t, dir) {
				relative, err := filepath.Rel(dir, file)
				require.NoError(t, err)
				files = append(files, relative)
			}
			require.Equal(t, tc.want, tablesOf(files))
		})
	}
}

func TestParquetCheck(t *testing.T) {
	testCases := []struct {
		name string
		// config is the writer's config, given a folder of the test's own.
		config  func(t *testing.T, dir string) *Config
		wantErr string
	}{
		{
			name: "creates a local path and finds it writable",
			config: func(_ *testing.T, dir string) *Config {
				return &Config{Path: filepath.Join(dir, "nested", "out")}
			},
		},
		{
			name: "a local path below a file fails",
			config: func(t *testing.T, dir string) *Config {
				file := filepath.Join(dir, "file")
				require.NoError(t, os.WriteFile(file, nil, 0o600))
				return &Config{Path: filepath.Join(file, "out")}
			},
			wantErr: "failed to create path",
		},
		{
			name: "a local path the writer may not write to fails",
			config: func(t *testing.T, dir string) *Config {
				require.NoError(t, os.Chmod(dir, 0o500))
				// TempDir's cleanup cannot remove a folder it may not write to.
				t.Cleanup(func() { require.NoError(t, os.Chmod(dir, 0o700)) })
				return &Config{Path: dir}
			},
			wantErr: "directory is not writable",
		},
		{
			name: "a config without a path or a bucket fails",
			config: func(*testing.T, string) *Config {
				return &Config{}
			},
			wantErr: "invalid configuration found",
		},
		{
			name: "writes a test object to the bucket",
			config: func(t *testing.T, _ string) *Config {
				return s3Config(destinationtest.NewS3Bucket(t))
			},
		},
		{
			name: "writes a test object to the Azure container",
			config: func(t *testing.T, _ string) *Config {
				return azureConfig(destinationtest.NewAzureContainer(t))
			},
		},
		{
			name: "a bucket the keys cannot write to fails",
			config: func(t *testing.T, _ string) *Config {
				config := s3Config(destinationtest.NewS3Bucket(t))
				config.SecretKey = "wrong"
				return config
			},
			wantErr: "failed to write test file to s3",
		},
		{
			name: "an Azure container of an auth type the writer does not know fails",
			config: func(*testing.T, string) *Config {
				return &Config{
					StorageType:             "Azure",
					AzureAuthType:           "unknown",
					AzureStorageAccountName: "account",
					AzureContainerName:      "container",
				}
			},
			wantErr: "failed to create object store",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := (&Parquet{config: tc.config(t, t.TempDir())}).Check(t.Context())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestParquetEvolveSchema(t *testing.T) {
	testCases := []struct {
		name          string
		normalization bool
		// readOnly bars new files in the table's folder once the first batch is written.
		readOnly bool
		// wantColumns are the columns of the evolved schema; a stream without normalization returns none.
		wantColumns []string
		wantFiles   int
		// wantEmailFiles counts the files whose schema holds the column the second batch adds.
		wantEmailFiles int
		wantErr        string
	}{
		{
			name:           "a new column starts a new file with the evolved schema",
			normalization:  true,
			wantColumns:    []string{constants.OlakeID, constants.OlakeTimestamp, constants.OpType, "email", "id", "name"},
			wantFiles:      2,
			wantEmailFiles: 1,
		},
		{
			name:      "a stream without normalization keeps writing to its file",
			wantFiles: 1,
		},
		{
			name:          "a table folder that bars new files fails",
			normalization: true,
			readOnly:      true,
			wantErr:       "failed to create new partition file",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			p := newParquet(t, dir, newStream(tc.normalization, "", map[string]types.DataType{"id": types.Int64, "name": types.String}), 0, 0)
			writeBatch(t, p, []types.RawRecord{rec(1, nil)})
			_, records, _, err := p.FlattenAndCleanData(t.Context(), []types.RawRecord{rec(2, map[string]any{"email": "b@example.com"})})
			require.NoError(t, err)
			if tc.readOnly {
				table := filepath.Dir(parquetFiles(t, dir)[0])
				require.NoError(t, os.Chmod(table, 0o500))
				// TempDir's cleanup cannot remove what a folder it may not write to holds.
				t.Cleanup(func() { require.NoError(t, os.Chmod(table, 0o700)) })
			}

			evolved, err := p.EvolveSchema(t.Context(), nil, nil)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NoError(t, p.Write(t.Context(), records))
			require.NoError(t, p.Close(t.Context(), nil))
			var columns []string
			if fields, isFields := evolved.(typeutils.Fields); isFields {
				columns = slices.Sorted(maps.Keys(fields))
			}
			require.Equal(t, tc.wantColumns, columns)
			files := parquetFiles(t, dir)
			require.Len(t, files, tc.wantFiles)
			emailFiles := 0
			for _, file := range files {
				if _, found := openParquet(t, file).Schema().Lookup("email"); found {
					emailFiles++
				}
			}
			require.Equal(t, tc.wantEmailFiles, emailFiles)
		})
	}
}

func TestParquetClose(t *testing.T) {
	dedupInserts := true
	testCases := []struct {
		name     string
		bucket   bool
		backfill bool
		// records are written before the close.
		records int
		// state is the sync's state the close commits.
		state any
		// corruptCheckpoint garbles the table's checkpoint between the writes and the close.
		corruptCheckpoint bool
		// readOnly bars removing the table's files before the close.
		readOnly bool
		canceled bool
		// wantFiles is how many files a local close leaves in the table.
		wantFiles int
		// wantState is the state the next writer on the table reads back.
		wantState *types.MetadataState
		wantErr   string
	}{
		{
			name:   "a change stream without records or state commits nothing",
			bucket: true,
		},
		{
			name:     "a canceled change stream without records fails",
			bucket:   true,
			canceled: true,
			wantErr:  "context canceled",
		},
		{
			name:    "a change stream state the writer cannot encode fails",
			bucket:  true,
			state:   func() {},
			wantErr: "failed to marshal parquet 2pc finish state",
		},
		{
			name:   "a change stream commits the dedup flag of its state",
			bucket: true,
			state: types.MetadataState{
				ID:           "cdc-1",
				State:        map[string]any{"lsn": "0/16B3748"},
				DedupInserts: &dedupInserts,
			},
			wantState: &types.MetadataState{
				ID:           "cdc-1",
				State:        map[string]any{"lsn": "0/16B3748"},
				DedupInserts: &dedupInserts,
			},
		},
		{
			name:              "a backfill over a checkpoint turned unreadable fails",
			bucket:            true,
			backfill:          true,
			corruptCheckpoint: true,
			wantErr:           "failed to unmarshal parquet 2pc metadata",
		},
		{
			name:   "a change stream over a checkpoint turned unreadable fails",
			bucket: true,
			state: types.MetadataState{
				ID:    "cdc-1",
				State: map[string]any{"lsn": "0/16B3748"},
			},
			corruptCheckpoint: true,
			wantErr:           "failed to unmarshal parquet 2pc metadata",
		},
		{
			name:      "a local close keeps the files it wrote",
			records:   1,
			wantFiles: 1,
		},
		{
			name:     "a canceled local close discards the files it wrote",
			records:  1,
			canceled: true,
		},
		{
			name:      "a canceled local close goes on when it cannot discard a file",
			records:   1,
			readOnly:  true,
			canceled:  true,
			wantFiles: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{Path: t.TempDir()}
			var bucket *destinationtest.Bucket
			if tc.bucket {
				bucket = destinationtest.NewS3Bucket(t)
				config = s3Config(bucket)
			}
			stream := tableStream("users")
			p := &Parquet{config: config}
			_, _, err := p.Setup(t.Context(), stream, nil, &destination.Options{ThreadID: "writer", Backfill: tc.backfill})
			require.NoError(t, err)
			if tc.records > 0 {
				writeBatch(t, p, recs(tc.records, nil))
			}
			if tc.corruptCheckpoint {
				bucket.Put("public/users/metadata.json", []byte("{"))
			}
			if tc.readOnly {
				table := filepath.Join(config.Path, "public", "users")
				require.NoError(t, os.Chmod(table, 0o500))
				// TempDir's cleanup cannot remove what a folder it may not write to holds.
				t.Cleanup(func() { require.NoError(t, os.Chmod(table, 0o700)) })
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err = p.Close(ctx, tc.state)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if !tc.bucket {
				require.Len(t, parquetFiles(t, config.Path), tc.wantFiles)
				return
			}
			_, state, err := (&Parquet{config: config}).Setup(t.Context(), stream, nil, &destination.Options{ThreadID: "reader"})
			require.NoError(t, err)
			require.Equal(t, tc.wantState, state)
		})
	}
}

func TestParquetType(t *testing.T) {
	testCases := []struct {
		name string
		want string
	}{
		{
			name: "is the parquet destination",
			want: "PARQUET",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Parquet{}).Type())
		})
	}
}

func TestParquetSpec(t *testing.T) {
	testCases := []struct {
		name string
		want any
	}{
		{
			name: "is the writer's config",
			want: Config{},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, (&Parquet{}).Spec())
		})
	}
}
