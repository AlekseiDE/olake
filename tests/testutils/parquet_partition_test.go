package testutils

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
)

// partitionFixtureRow is a row of the data files the layout tests build: an integer, a text and a timestamp column,
// the last two nullable, and a boolean, a double, a float and a bytes column for the folder names of those types.
type partitionFixtureRow struct {
	ID    int64      `parquet:"id"`
	Name  *string    `parquet:"name,optional"`
	TS    *time.Time `parquet:"ts,optional,timestamp(microsecond)"`
	Flag  bool       `parquet:"flag"`
	Score float64    `parquet:"score"`
	Ratio float32    `parquet:"ratio"`
	Raw   []byte     `parquet:"raw"`
	Small int32      `parquet:"small"`
	// Synced is _olake_timestamp, the sync time the writer partitions on for the column now()
	Synced *time.Time `parquet:"_olake_timestamp,optional,timestamp(microsecond)"`
}

func fixtureRow(id int64, name *string, ts *time.Time) partitionFixtureRow {
	return partitionFixtureRow{ID: id, Name: name, TS: ts}
}

func fixtureFile(t *testing.T, key string, rows ...partitionFixtureRow) parquetObject {
	t.Helper()
	var buffer bytes.Buffer
	writer := parquet.NewGenericWriter[partitionFixtureRow](&buffer)
	if _, err := writer.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return parquetObject{key: key, data: buffer.Bytes()}
}

func ptr[T any](value T) *T { return &value }

func TestCheckParquetPartitions(t *testing.T) {
	leapDay := time.Date(2024, 2, 29, 23, 59, 59, 0, time.UTC)
	newYear := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		regex   string
		objects []parquetObject
		// failure is a text the one failure must hold; "" expects none
		failure string
		// also, when set, is a text a second failure must hold
		also string
	}{
		{
			name:    "no regex, files in the table folder",
			objects: []parquetObject{fixtureFile(t, "a.parquet", fixtureRow(1, ptr("x"), &leapDay))},
		},
		{
			name:    "no regex, a file in a folder",
			objects: []parquetObject{fixtureFile(t, "1/a.parquet", fixtureRow(1, ptr("x"), &leapDay))},
			failure: "outside the table folder",
		},
		{
			// what the Parquet writer does with an Iceberg regex: it drops the group and writes to the table folder
			name:    "an Iceberg regex leaves the table unpartitioned",
			regex:   "/{id,identity}",
			objects: []parquetObject{fixtureFile(t, "a.parquet", fixtureRow(1, ptr("x"), &leapDay))},
		},
		{
			name:  "a column as it is: a folder per value",
			regex: "/{id,,}",
			objects: []parquetObject{
				fixtureFile(t, "1/a.parquet", fixtureRow(1, ptr("x"), &leapDay), fixtureRow(1, ptr("y"), &newYear)),
				fixtureFile(t, "2/b.parquet", fixtureRow(2, ptr("x"), &leapDay)),
			},
		},
		{
			name:    "a regex that was not applied: the file is in the table folder",
			regex:   "/{id,,}",
			objects: []parquetObject{fixtureFile(t, "a.parquet", fixtureRow(1, ptr("x"), &leapDay))},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			// a time's folder name is parsed back, so the second value is also in the folder of another time
			name:    "two values in one folder, within a file",
			regex:   "/{ts,,}",
			objects: []parquetObject{fixtureFile(t, leapDay.String()+"/a.parquet", fixtureRow(1, nil, &leapDay), fixtureRow(2, nil, &newYear))},
			failure: "a folder holding two values",
			also:    "a row in the folder of another time",
		},
		{
			name:  "two values in one folder, across files",
			regex: "/{ts,,}",
			objects: []parquetObject{
				fixtureFile(t, leapDay.String()+"/a.parquet", fixtureRow(1, nil, &leapDay)),
				fixtureFile(t, leapDay.String()+"/b.parquet", fixtureRow(2, nil, &newYear)),
			},
			failure: "a folder holding two values",
			also:    "a row in the folder of another time",
		},
		{
			// the writer prints the time in the driver's zone, with every digit the driver read: the folder names the
			// stored instant all the same
			name:  "a time as it is: the folder name is the stored instant in any zone",
			regex: "/{ts,,}",
			objects: []parquetObject{
				fixtureFile(t, leapDay.In(time.FixedZone("IST", 5*3600+30*60)).String()+"/a.parquet", fixtureRow(1, nil, &leapDay)),
				fixtureFile(t, newYear.Add(300*time.Nanosecond).In(time.FixedZone("", -7*3600)).String()+"/b.parquet", fixtureRow(2, nil, &newYear)),
			},
		},
		{
			name:    "a time as it is, in the folder of another time",
			regex:   "/{ts,,}",
			objects: []parquetObject{fixtureFile(t, newYear.String()+"/a.parquet", fixtureRow(1, nil, &leapDay))},
			failure: "a row in the folder of another time",
		},
		{
			name:    "a time as it is, in a folder whose name is not a time",
			regex:   "/{ts,,}",
			objects: []parquetObject{fixtureFile(t, "x/a.parquet", fixtureRow(1, nil, &leapDay))},
			failure: "a folder whose name is not a time",
		},
		{
			name:    "an integer in the folder of another value",
			regex:   "/{id,,}",
			objects: []parquetObject{fixtureFile(t, "2/a.parquet", fixtureRow(1, nil, nil))},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:    "a text in the folder of another value",
			regex:   "/{name,,}",
			objects: []parquetObject{fixtureFile(t, "y/a.parquet", fixtureRow(1, ptr("x"), nil))},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			// what the writer prints for each type: fmt "%v" of the typed value, and base64 for bytes
			name:  "the folder is named after the value: boolean, double, float and bytes",
			regex: "/{flag,,}/{score,,}/{ratio,,}/{raw,,}",
			objects: []parquetObject{fixtureFile(t, "true/1.234567e+06/-0.5/AP%2F%2B/a.parquet",
				partitionFixtureRow{ID: 1, Flag: true, Score: 1234567, Ratio: -0.5, Raw: []byte{0x00, 0xff, 0xfe}})},
		},
		{
			name:    "a text is the folder as it is, special characters included",
			regex:   "/{name,,}",
			objects: []parquetObject{fixtureFile(t, "line1\nline2 \"q\" 世界/a.parquet", fixtureRow(1, ptr("line1\nline2 \"q\" 世界"), nil))},
		},
		{
			name:  "every granularity, in UTC",
			regex: "/{ts,,YYYY}/{ts,,MM}/{ts,,DD}/{ts,,HH}/{ts,,WW}",
			objects: []parquetObject{
				fixtureFile(t, "2024/02/29/23/09/a.parquet", fixtureRow(1, nil, &leapDay)),
				fixtureFile(t, "2025/01/01/00/01/b.parquet", fixtureRow(2, nil, &newYear)),
			},
		},
		{
			name:    "a row in the folder of another day",
			regex:   "/{ts,,DD}",
			objects: []parquetObject{fixtureFile(t, "29/a.parquet", fixtureRow(1, nil, &leapDay), fixtureRow(2, nil, &newYear))},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:  "a null is in the default folder, the group's own or default_<column>",
			regex: "/{name,,}/{ts,'unknown',DD}",
			objects: []parquetObject{
				fixtureFile(t, "default_name/unknown/a.parquet", fixtureRow(1, nil, nil)),
				fixtureFile(t, "x/29/b.parquet", fixtureRow(2, ptr("x"), &leapDay)),
			},
		},
		{
			name:    "a null outside the default folder",
			regex:   "/{name,,}",
			objects: []parquetObject{fixtureFile(t, "x/a.parquet", fixtureRow(1, nil, nil))},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			// the writer joins the path, and the join drops the empty segment
			name:    "an empty text gives no folder",
			regex:   "/{id,,}/{name,,}/{ts,,DD}",
			objects: []parquetObject{fixtureFile(t, "1/29/a.parquet", fixtureRow(1, ptr(""), &leapDay))},
		},
		{
			name:    "text between the groups is a folder of its own",
			regex:   "/by_day/{ts,,DD}",
			objects: []parquetObject{fixtureFile(t, "by_day/29/a.parquet", fixtureRow(1, nil, &leapDay))},
		},
		{
			// now() is the sync time, which a row keeps in _olake_timestamp, not a column of the source
			name:  "now() is the folder of the sync time",
			regex: "/synced/{now(),,YYYY}/{ts,,WW}",
			objects: []parquetObject{fixtureFile(t, "synced/2025/09/a.parquet",
				partitionFixtureRow{ID: 1, TS: &leapDay, Synced: &newYear})},
		},
		{
			name:  "now() in the folder of another year",
			regex: "/{now(),,YYYY}",
			objects: []parquetObject{fixtureFile(t, "2024/a.parquet",
				partitionFixtureRow{ID: 1, Synced: &newYear})},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:    "a column the file does not have reads as null",
			regex:   "/{missing,,}",
			objects: []parquetObject{fixtureFile(t, "default_missing/a.parquet", fixtureRow(1, nil, nil))},
		},
		{
			name:    "a value with a slash is more than one folder deep",
			regex:   "/{name,,}/{ts,,DD}",
			objects: []parquetObject{fixtureFile(t, "a/b/29/a.parquet", fixtureRow(1, ptr("a/b"), &leapDay))},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failures, _, err := checkParquetPartitions(tc.objects, tc.regex)
			if err != nil {
				t.Fatal(err)
			}
			if tc.failure == "" {
				if len(failures) != 0 {
					t.Fatalf("expected no failure, got %v", failures)
				}
				return
			}
			if tc.also != "" {
				if len(failures) != 2 || !strings.Contains(strings.Join(failures, "\n"), tc.failure) || !strings.Contains(strings.Join(failures, "\n"), tc.also) {
					t.Fatalf("expected two failures holding %q and %q, got %v", tc.failure, tc.also, failures)
				}
				return
			}
			if len(failures) != 1 || !strings.Contains(failures[0], tc.failure) {
				t.Fatalf("expected one failure holding %q, got %v", tc.failure, failures)
			}
		})
	}
}

// A granularity on a text column cannot be worked out here (the writer may or may not parse the text as a time):
// the row's folder is then only required to exist, and the group is reported as not compared.
func TestCheckParquetPartitionsReportsAGranularityItCannotName(t *testing.T) {
	objects := []parquetObject{fixtureFile(t, "07/a.parquet", fixtureRow(1, ptr("x"), nil))}
	failures, unnamed, err := checkParquetPartitions(objects, "/{name,,DD}")
	if err != nil {
		t.Fatal(err)
	}
	if len(failures) != 0 || len(unnamed) != 1 || unnamed[0] != "{name,DD}" {
		t.Fatalf("expected no failure and {name,DD} as not compared, got failures %v and %v", failures, unnamed)
	}
}

// A granularity on a column that is not stored as a time follows the writer (getPartitionedFilePath in
// destination/parquet/parquet.go): an int64 is read as seconds after the epoch, and a value that does not convert to
// a time (an int32, a double, a float, a boolean) names the folder as it is. Every one of these is compared.
func TestCheckParquetPartitionsGranularityOnAValueThatIsNoTime(t *testing.T) {
	// an int64 far outside the years 1 to 9999 is kept in them, the way typeutils.ReformatDate keeps it
	for seconds, wantYear := range map[int64]int{-62135596801: 1970, 9223372036854775807: 9999, 100000: 1970} {
		if got := parquetEpochTime(seconds).UTC().Year(); got != wantYear {
			t.Errorf("parquetEpochTime(%d) is in year %d, want %d", seconds, got, wantYear)
		}
	}
	// id 100000 is 1970-01-02 03:46:40 UTC: day 02, hour 03
	row := partitionFixtureRow{ID: 100000, Small: 12345, Score: -0.5, Ratio: 1.5, Flag: true}
	for _, tc := range []struct {
		name, regex, key string
		ok               bool
	}{
		{"an int64 under DD is the day of its epoch seconds", "/{id,,DD}", "02/a.parquet", true},
		{"an int64 under HH is the hour of its epoch seconds", "/{id,,HH}", "03/a.parquet", true},
		{"an int64 in its own value's folder", "/{id,,DD}", "100000/a.parquet", false},
		{"an int32 under DD is its value", "/{small,,DD}", "12345/a.parquet", true},
		{"an int32 in a day folder", "/{small,,DD}", "01/a.parquet", false},
		{"a double, a float and a boolean under DD are their values", "/{score,,DD}/{ratio,,MM}/{flag,,YYYY}", "-0.5/1.5/true/a.parquet", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failures, unnamed, err := checkParquetPartitions([]parquetObject{fixtureFile(t, tc.key, row)}, tc.regex)
			if err != nil {
				t.Fatal(err)
			}
			if len(unnamed) != 0 {
				t.Fatalf("expected every group compared, got %v not compared", unnamed)
			}
			if tc.ok != (len(failures) == 0) {
				t.Fatalf("ok = %v, got failures %v", tc.ok, failures)
			}
		})
	}
}

// A folder name the writer gave a time is parsed back to that time, whatever zone it was printed in.
func TestParquetFolderTime(t *testing.T) {
	instant := time.Date(2024, 2, 29, 23, 59, 58, 123456789, time.UTC)
	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{instant.String(), true},
		{instant.In(time.FixedZone("IST", 5*3600+30*60)).String(), true},
		{instant.In(time.FixedZone("", -7*3600)).String(), true}, // a zone with no name prints its offset twice
		{instant.String() + " m=+0.000000001", true},             // a monotonic reading after the zone
		{"2024-02-29", false},
		{"x", false},
	} {
		got, ok := parquetFolderTime(tc.name)
		if ok != tc.ok || (ok && !got.Equal(instant)) {
			t.Errorf("%q: got %s (ok %v), want %s (ok %v)", tc.name, got, ok, instant, tc.ok)
		}
	}
}

// The parser reads a regex the way the writer does (getPartitionedFilePath in destination/parquet/parquet.go),
// including what the writer does with a group it cannot use.
func TestParseParquetPartitionRegex(t *testing.T) {
	group := func(column, defaultFolder, granularity string) parquetPartitionPart {
		return parquetPartitionPart{group: &parquetPartitionGroup{Column: column, Default: defaultFolder, Granularity: granularity}}
	}
	text := func(literal string) parquetPartitionPart { return parquetPartitionPart{literal: literal} }
	for _, tc := range []struct {
		name  string
		regex string
		want  []parquetPartitionPart
	}{
		{name: "no regex", regex: "", want: nil},
		{name: "one group", regex: "/{id,none,}", want: []parquetPartitionPart{text("/"), group("id", "none", "")}},
		{name: "an empty default is default_<column>", regex: "/{id,,}", want: []parquetPartitionPart{text("/"), group("id", "default_id", "")}},
		{name: "a granularity", regex: "/{ts,,DD}", want: []parquetPartitionPart{text("/"), group("ts", "default_ts", "DD")}},
		{
			name: "groups in order, with the text between and after them", regex: "/a/{id,,}/b/{ts,,HH}/c",
			want: []parquetPartitionPart{text("/a/"), group("id", "default_id", ""), text("/b/"), group("ts", "default_ts", "HH"), text("/c")},
		},
		{name: "spaces around a part are dropped", regex: "/{ id , unknown , DD }", want: []parquetPartitionPart{text("/"), group("id", "unknown", "DD")}},
		{name: "single quotes around a part are dropped", regex: "/{'id','unknown','DD'}", want: []parquetPartitionPart{text("/"), group("id", "unknown", "DD")}},
		// the writer trims the quotes before the spaces, so quotes inside spaces stay: this is its behavior, kept as it is
		{name: "quotes inside spaces stay", regex: "/{id, 'unknown' ,DD}", want: []parquetPartitionPart{text("/"), group("id", "'unknown'", "DD")}},
		{name: "the sync time", regex: "/{now(),,YYYY}", want: []parquetPartitionPart{text("/"), group("now()", "default_now()", "YYYY")}},
		// the writer replaces a group of fewer than three parts with nothing, so it is no part here
		{name: "an Iceberg group is dropped", regex: "/{id,identity}", want: []parquetPartitionPart{text("/")}},
		{name: "a dropped group between kept ones", regex: "/{id,,}/{x,bucket[4]}/{ts,,DD}", want: []parquetPartitionPart{text("/"), group("id", "default_id", ""), text("/"), text("/"), group("ts", "default_ts", "DD")}},
		// the writer's pattern needs something between the braces, so "{}" stays as text
		{name: "empty braces are text", regex: "/{}/{id,,}", want: []parquetPartitionPart{text("/{}/"), group("id", "default_id", "")}},
		{name: "a fourth part is ignored", regex: "/{id,none,DD,extra}", want: []parquetPartitionPart{text("/"), group("id", "none", "DD")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := parseParquetPartitionRegex(tc.regex)
			if len(got) != len(tc.want) {
				t.Fatalf("got %d parts, want %d: %+v", len(got), len(tc.want), got)
			}
			for i := range got {
				if got[i].literal != tc.want[i].literal || (got[i].group == nil) != (tc.want[i].group == nil) ||
					(got[i].group != nil && *got[i].group != *tc.want[i].group) {
					t.Fatalf("part %d: got %+v %+v, want %+v %+v", i, got[i].literal, got[i].group, tc.want[i].literal, tc.want[i].group)
				}
			}
		})
	}
}

// The folder of an instant under each granularity is what the writer prints: two digits, the year as it is, in UTC.
func TestParquetGranularityValue(t *testing.T) {
	east := time.FixedZone("east", 5*3600+30*60)
	for _, tc := range []struct {
		granularity string
		instant     time.Time
		want        string
		known       bool
	}{
		{"HH", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "05", true},
		{"DD", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "29", true},
		{"MM", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "02", true},
		{"YYYY", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "2024", true},
		// ISO weeks: 2024-12-30 is in week 1 of 2025, 2023-01-01 in week 52 of 2022
		{"WW", time.Date(2024, 12, 30, 0, 0, 0, 0, time.UTC), "01", true},
		{"WW", time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC), "52", true},
		// 01:00 at +05:30 is 19:30 the day before in UTC, which is what the writer partitions on
		{"HH", time.Date(2024, 3, 1, 1, 0, 0, 0, east), "19", true},
		{"DD", time.Date(2024, 3, 1, 1, 0, 0, 0, east), "29", true},
		{"MM", time.Date(2024, 3, 1, 1, 0, 0, 0, east), "02", true},
		// the year is printed as a number, with no padding
		{"YYYY", time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC), "1", true},
		{"YYYY", time.Date(987, 6, 5, 0, 0, 0, 0, time.UTC), "987", true},
		// a granularity the writer does not know is no granularity to it
		{"QQ", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "", false},
		{"dd", time.Date(2024, 2, 29, 5, 7, 9, 0, time.UTC), "", false},
	} {
		got, known := parquetGranularityValue(tc.granularity, tc.instant)
		if got != tc.want || known != tc.known {
			t.Errorf("%s of %s: got %q (known %v), want %q (known %v)", tc.granularity, tc.instant.Format(time.RFC3339), got, known, tc.want, tc.known)
		}
	}
}

// typedFixtureRow has a column of every type the layout check tells apart.
type typedFixtureRow struct {
	Small   int32     `parquet:"small"`
	Big     int64     `parquet:"big"`
	Flag    bool      `parquet:"flag"`
	Ratio   float32   `parquet:"ratio"`
	Score   float64   `parquet:"score"`
	Text    string    `parquet:"text"`
	Raw     []byte    `parquet:"raw"`
	Millis  time.Time `parquet:"millis,timestamp(millisecond)"`
	Micros  time.Time `parquet:"micros,timestamp(microsecond)"`
	Nanos   time.Time `parquet:"nanos,timestamp(nanosecond)"`
	Day     int32     `parquet:"day,date"`
	Amount  int64     `parquet:"amount,decimal(2:10)"`
	Maybe   *int64    `parquet:"maybe,optional"`
	Renamed int64     `parquet:"my_col_"`
	Synced  time.Time `parquet:"_olake_timestamp,timestamp(microsecond)"`
}

func typedFixtureFile(t *testing.T, rows ...typedFixtureRow) *parquet.File {
	t.Helper()
	var buffer bytes.Buffer
	writer := parquet.NewGenericWriter[typedFixtureRow](&buffer)
	if _, err := writer.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := parquet.OpenFile(bytes.NewReader(buffer.Bytes()), int64(buffer.Len()))
	if err != nil {
		t.Fatal(err)
	}
	return file
}

// A partition column is found by the name the destination gives it, and read by its stored type: the folder name the
// writer prints for a value as it is, and the instant a granularity is taken from.
func TestParquetPartitionColumnAndCells(t *testing.T) {
	instant := time.Date(2024, 2, 29, 23, 59, 58, 123456000, time.UTC)
	synced := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	file := typedFixtureFile(t,
		typedFixtureRow{Small: -7, Big: 1234567890123, Flag: true, Ratio: 0.5, Score: -1234567, Text: "a b/c", Raw: []byte{0xff, 0x00},
			Millis: instant, Micros: instant, Nanos: instant, Day: 19782, Amount: 12345, Maybe: nil, Renamed: 9, Synced: synced},
		typedFixtureRow{Maybe: ptr(int64(4)), Millis: instant, Micros: instant, Nanos: instant, Synced: synced},
	)
	for _, tc := range []struct {
		column string
		// name is the folder of the first row's value as it is; "-" when the stored type does not give it
		name string
		// instant is the first row's value as an instant; zero when the column is no timestamp or date
		instant time.Time
	}{
		{column: "small", name: "-7"},
		{column: "big", name: "1234567890123"},
		{column: "flag", name: "true"},
		{column: "ratio", name: "0.5"},
		{column: "score", name: "-1.234567e+06"},
		{column: "text", name: "a b/c"},
		{column: "raw", name: "%2FwA%3D"},
		{column: "millis", name: "-", instant: instant.Truncate(time.Millisecond)},
		{column: "micros", name: "-", instant: instant},
		{column: "nanos", name: "-", instant: instant},
		{column: "day", name: "-", instant: time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC)},
		{column: "amount", name: "123.45"},
		// the writer looks a column up by its destination name first: lower case, every other symbol an underscore
		{column: "My Col!", name: "9"},
		// the sync time is the column _olake_timestamp
		{column: "now()", name: "-", instant: synced},
	} {
		t.Run(tc.column, func(t *testing.T) {
			group := &parquetPartitionGroup{Column: tc.column}
			if column := parquetPartitionColumnOf(file.Schema(), group); column.index < 0 {
				t.Fatalf("the column was not found in the file")
			}
			cells, err := readParquetPartitionCells(file, []*parquetPartitionGroup{group})
			if err != nil {
				t.Fatal(err)
			}
			cell := cells[0][0]
			if cell.null {
				t.Fatal("the first row's value read as null")
			}
			if wantNamed := tc.name != "-"; cell.named != wantNamed || (wantNamed && cell.name != tc.name) {
				t.Errorf("folder name: got %q (named %v), want %q", cell.name, cell.named, tc.name)
			}
			if wantTimed := !tc.instant.IsZero(); cell.timed != wantTimed || (wantTimed && !cell.instant.Equal(tc.instant)) {
				t.Errorf("instant: got %s (timed %v), want %s", cell.instant.UTC().Format(time.RFC3339Nano), cell.timed, tc.instant.Format(time.RFC3339Nano))
			}
		})
	}

	t.Run("a null and a value of one column", func(t *testing.T) {
		cells, err := readParquetPartitionCells(file, []*parquetPartitionGroup{{Column: "maybe"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(cells) != 2 || !cells[0][0].null || cells[1][0].null || cells[1][0].name != "4" {
			t.Fatalf("got %+v, want a null then the value 4", cells)
		}
	})
	t.Run("a column the file does not have reads as null in every row", func(t *testing.T) {
		group := &parquetPartitionGroup{Column: "missing"}
		if column := parquetPartitionColumnOf(file.Schema(), group); column.index != -1 {
			t.Fatalf("got index %d, want -1", column.index)
		}
		cells, err := readParquetPartitionCells(file, []*parquetPartitionGroup{group})
		if err != nil {
			t.Fatal(err)
		}
		if len(cells) != 2 || !cells[0][0].null || !cells[1][0].null {
			t.Fatalf("got %+v, want two nulls", cells)
		}
	})
	t.Run("one cell per group, in the order of the groups", func(t *testing.T) {
		cells, err := readParquetPartitionCells(file, []*parquetPartitionGroup{{Column: "text"}, {Column: "small"}, {Column: "text"}})
		if err != nil {
			t.Fatal(err)
		}
		if row := cells[0]; len(row) != 3 || row[0].name != "a b/c" || row[1].name != "-7" || row[2].name != "a b/c" {
			t.Fatalf("got %+v", cells[0])
		}
	})
}

// The folder of a row is built the way the writer builds it: every group replaced by its folder name, then joined to
// the table folder, which cleans the path.
func TestParquetFolderPattern(t *testing.T) {
	instant := time.Date(2024, 2, 29, 23, 0, 0, 0, time.UTC)
	named := func(name string) parquetPartitionCell {
		return parquetPartitionCell{text: name, name: name, named: true}
	}
	raw := func(name string) parquetPartitionCell {
		return parquetPartitionCell{text: name, name: name, named: true, raw: true}
	}
	timed := parquetPartitionCell{text: "ts", instant: instant, timed: true}
	null := parquetPartitionCell{null: true}
	other := parquetPartitionCell{text: "x"} // a type whose folder name is not worked out
	for _, tc := range []struct {
		name  string
		regex string
		cells []parquetPartitionCell
		want  string
	}{
		{name: "no regex is the table folder", regex: "", want: "^$"},
		{name: "a value as it is", regex: "/{a,,}", cells: []parquetPartitionCell{named("7")}, want: "^/7$"},
		{name: "a granularity", regex: "/{t,,DD}", cells: []parquetPartitionCell{timed}, want: "^/29$"},
		{name: "a null is the group's default", regex: "/{a,none,}/{t,,HH}", cells: []parquetPartitionCell{null, null}, want: "^/none/default_t$"},
		{name: "text around the groups", regex: "/x/{a,,}/y", cells: []parquetPartitionCell{named("7")}, want: "^/x/7/y$"},
		{name: "a trailing slash is dropped", regex: "/{a,,}/", cells: []parquetPartitionCell{named("7")}, want: "^/7$"},
		{name: "an empty value gives no folder", regex: "/{a,,}/{b,,}", cells: []parquetPartitionCell{named(""), named("7")}, want: "^/7$"},
		{name: "every value empty is the table folder", regex: "/{a,,}/{b,,}", cells: []parquetPartitionCell{named(""), named("")}, want: "^$"},
		{name: "a dot folder is dropped by the join", regex: "/{a,,}/{b,,}", cells: []parquetPartitionCell{named("."), named("7")}, want: "^/7$"},
		{name: "a value with a slash is two folders", regex: "/{a,,}", cells: []parquetPartitionCell{named("x/y")}, want: "^/x/y$"},
		{name: "a value is matched as text, not as a pattern", regex: "/{a,,}", cells: []parquetPartitionCell{named("a.b*(c)")}, want: `^/a\.b\*\(c\)$`},
		{name: "a name that is not worked out is any text", regex: "/{a,,}/{t,,DD}", cells: []parquetPartitionCell{other, timed}, want: "^/.+/29$"},
		{name: "a granularity on a text is any text", regex: "/{a,,DD}", cells: []parquetPartitionCell{named("7")}, want: "^/.+$"},
		{name: "a granularity on a value that is no time is the value", regex: "/{a,,DD}", cells: []parquetPartitionCell{raw("7")}, want: "^/7$"},
		{name: "a granularity on an int64 is its epoch time's", regex: "/{a,,DD}", cells: []parquetPartitionCell{{text: "86400", seconds: 86400, epoch: true}}, want: "^/02$"},
		{name: "a time as it is is captured", regex: "/{t,,}/{a,,}", cells: []parquetPartitionCell{timed, named("7")}, want: "^/([^/]+)/7$"},
		{name: "a granularity the writer does not know is any text", regex: "/{t,,QQ}", cells: []parquetPartitionCell{timed}, want: "^/.+$"},
		{name: "a dropped group leaves its text", regex: "/{a,identity}/{b,,}", cells: []parquetPartitionCell{named("7")}, want: "^/7$"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := parquetFolderPattern(parseParquetPartitionRegex(tc.regex), tc.cells, map[string]bool{})
			if got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}

	// the values of the columns partitioned on as they are, by which a folder is held to one value
	_, values, _ := parquetFolderPattern(parseParquetPartitionRegex("/{a,,}/{t,,DD}/{b,,}"), []parquetPartitionCell{named("7"), timed, null}, map[string]bool{})
	if values != `a="7", b=null` {
		t.Fatalf(`got %s, want a="7", b=null`, values)
	}
}

// A decimal's folder name is its unscaled integer printed at the column's scale, every digit of the scale included,
// whichever physical type stores it.
func TestParquetDecimalName(t *testing.T) {
	for _, tc := range []struct {
		kind  parquet.Kind
		value parquet.Value
		scale int32
		want  string
	}{
		{parquet.Int32, parquet.Int32Value(12345), 2, "123.45"},
		{parquet.Int32, parquet.Int32Value(-5), 3, "-0.005"},
		{parquet.Int64, parquet.Int64Value(1200), 2, "12.00"},
		{parquet.Int64, parquet.Int64Value(7), 0, "7"},
		{parquet.FixedLenByteArray, parquet.FixedLenByteArrayValue([]byte{0x00, 0x30, 0x39}), 2, "123.45"},
		{parquet.FixedLenByteArray, parquet.FixedLenByteArrayValue([]byte{0xff, 0xcf, 0xc7}), 2, "-123.45"},
		{parquet.ByteArray, parquet.ByteArrayValue([]byte{0x00}), 2, "0.00"},
	} {
		if got := parquetDecimalName(tc.kind, tc.scale)(tc.value); got != tc.want {
			t.Errorf("%v at scale %d: got %q, want %q", tc.value, tc.scale, got, tc.want)
		}
	}
	if parquetDecimalName(parquet.Double, 2) != nil {
		t.Error("a double is no decimal type, want nil")
	}
}

// rawFixtureRow is a row of a file synced with normalization off: the olake columns and the source row as JSON in
// "data". The file has no source column.
type rawFixtureRow struct {
	OlakeID string     `parquet:"_olake_id"`
	Synced  *time.Time `parquet:"_olake_timestamp,optional,timestamp(microsecond)"`
	Data    string     `parquet:"data,json"`
}

func rawFixtureFile(t *testing.T, key string, data ...string) parquetObject {
	t.Helper()
	var buffer bytes.Buffer
	writer := parquet.NewGenericWriter[rawFixtureRow](&buffer)
	for i, row := range data {
		if _, err := writer.Write([]rawFixtureRow{{OlakeID: string(rune('a' + i)), Data: row}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return parquetObject{key: key, data: buffer.Bytes()}
}

// With normalization off the partition column is a field of the "data" JSON: the folder checks read it from there.
func TestCheckParquetPartitionsReadsTheDataColumn(t *testing.T) {
	for _, tc := range []struct {
		name    string
		regex   string
		objects []parquetObject
		failure string // a text the one failure must hold; "" expects none
		unnamed int
	}{
		{
			name:    "a whole number names its folder",
			regex:   "/{id,null_id,}",
			objects: []parquetObject{rawFixtureFile(t, "1/a.parquet", `{"id":1}`), rawFixtureFile(t, "2/a.parquet", `{"id":2}`)},
		},
		{
			name:    "a whole number in another value's folder",
			regex:   "/{id,null_id,}",
			objects: []parquetObject{rawFixtureFile(t, "2/a.parquet", `{"id":1}`)},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:    "a null and a missing field are in the default folder",
			regex:   "/{id,null_id,}",
			objects: []parquetObject{rawFixtureFile(t, "null_id/a.parquet", `{"id":null}`, `{"other":1}`)},
		},
		{
			name:    "a null field outside the default folder",
			regex:   "/{id,null_id,}",
			objects: []parquetObject{rawFixtureFile(t, "1/a.parquet", `{"id":null}`)},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:    "a value outside the default folder is not read as null",
			regex:   "/{id,null_id,}",
			objects: []parquetObject{rawFixtureFile(t, "null_id/a.parquet", `{"id":1}`)},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			// the writer's folder name of a text is not worked out, so any folder passes, but one folder holds one value
			name:    "a text may be in any folder",
			regex:   "/{name,null_name,}",
			objects: []parquetObject{rawFixtureFile(t, "x/a.parquet", `{"name":"x"}`), rawFixtureFile(t, "y/a.parquet", `{"name":"y"}`)},
		},
		{
			name:    "two texts in one folder",
			regex:   "/{name,null_name,}",
			objects: []parquetObject{rawFixtureFile(t, "x/a.parquet", `{"name":"x"}`, `{"name":"y"}`)},
			failure: "a folder holding two values of a column partitioned on as it is",
		},
		{
			// the source name is looked up as written first, then reformatted
			name:    "a source name that is not the destination name",
			regex:   "/{userId,null_userid,}",
			objects: []parquetObject{rawFixtureFile(t, "7/a.parquet", `{"userId":7}`)},
		},
		{
			// the JSON does not tell an int64 from an int32, nor a time from a text
			name:    "a granularity is not compared",
			regex:   "/{ts,null_ts,YYYY}",
			objects: []parquetObject{rawFixtureFile(t, "2024/a.parquet", `{"ts":"2024-02-29T23:59:59Z"}`)},
			unnamed: 1,
		},
		{
			name:    "a null field under a granularity is still in the default folder",
			regex:   "/{ts,null_ts,YYYY}",
			objects: []parquetObject{rawFixtureFile(t, "2024/a.parquet", `{"ts":null}`)},
			failure: "a row in a folder its partition columns do not give",
		},
		{
			name:    "no regex, files in the table folder",
			objects: []parquetObject{rawFixtureFile(t, "a.parquet", `{"id":1}`)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failures, unnamed, err := checkParquetPartitions(tc.objects, tc.regex)
			if err != nil {
				t.Fatal(err)
			}
			if len(unnamed) != tc.unnamed {
				t.Errorf("unnamed groups = %v, want %d", unnamed, tc.unnamed)
			}
			switch {
			case tc.failure == "" && len(failures) > 0:
				t.Fatalf("unexpected failures: %v", failures)
			case tc.failure != "" && (len(failures) != 1 || !strings.Contains(failures[0], tc.failure)):
				t.Fatalf("failures = %v, want one holding %q", failures, tc.failure)
			}
		})
	}
}

func TestParquetDataCellFailsOnTextThatIsNoObject(t *testing.T) {
	if _, err := parquetDataCell([]byte("not json"), "id"); err == nil {
		t.Fatal("a data column that is not a JSON object must be an error")
	}
}
