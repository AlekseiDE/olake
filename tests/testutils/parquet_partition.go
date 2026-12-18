package testutils

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"
)

const (
	// parquetNowColumn is the column name that makes the Parquet writer partition on the sync time, which a
	// row keeps in _olake_timestamp.
	parquetNowColumn      = "now()"
	parquetOlakeTimestamp = "_olake_timestamp"
	// parquetDataColumn is the column a stream synced with normalization off keeps each source row in, as JSON.
	parquetDataColumn = "data"
)

// parquetPartitionGroupPattern finds the groups of a Parquet partition regex. It is the writer's own pattern
// (constants.PartitionRegexParquet), so the check takes for a group exactly what the writer does: "{}" is none.
var parquetPartitionGroupPattern = regexp.MustCompile(`\{([^}]+)\}`)

// parquetPartitionGroup is one "{column,default,granularity}" group of a Parquet partition regex: three parts where
// the Iceberg writer reads two ("{column,transform}"). The column now() is the sync time. The writer drops a group
// with fewer than three parts without an error (getPartitionedFilePath in destination/parquet/parquet.go), so an
// Iceberg regex leaves a Parquet table unpartitioned.
type parquetPartitionGroup struct {
	Column      string
	Default     string // the folder of a row whose column is null
	Granularity string // "" partitions on the value as it is
}

// parquetPartitionPart is a piece of a Parquet partition regex: literal text, or a group.
type parquetPartitionPart struct {
	literal string
	group   *parquetPartitionGroup
}

// parseParquetPartitionRegex splits a Parquet partition regex into its literal text and its groups, the way the
// writer reads it. A group with fewer than three parts becomes the empty text the writer replaces it with.
func parseParquetPartitionRegex(regex string) []parquetPartitionPart {
	var parts []parquetPartitionPart
	last := 0
	for _, location := range parquetPartitionGroupPattern.FindAllStringSubmatchIndex(regex, -1) {
		if location[0] > last {
			parts = append(parts, parquetPartitionPart{literal: regex[last:location[0]]})
		}
		last = location[1]
		tokens := strings.Split(regex[location[2]:location[3]], ",")
		if len(tokens) < 3 {
			continue
		}
		clean := func(token string) string { return strings.TrimSpace(strings.Trim(token, `'`)) }
		group := &parquetPartitionGroup{Column: clean(tokens[0]), Default: clean(tokens[1]), Granularity: clean(tokens[2])}
		if group.Default == "" {
			group.Default = "default_" + group.Column
		}
		parts = append(parts, parquetPartitionPart{group: group})
	}
	if last < len(regex) {
		parts = append(parts, parquetPartitionPart{literal: regex[last:]})
	}
	return parts
}

// parquetGranularityValue is the folder name the writer gives an instant under a granularity. ok is false for a
// granularity the writer does not know, which it treats as none.
func parquetGranularityValue(granularity string, instant time.Time) (value string, ok bool) {
	instant = instant.UTC()
	switch granularity {
	case "HH":
		return fmt.Sprintf("%02d", instant.Hour()), true
	case "DD":
		return fmt.Sprintf("%02d", instant.Day()), true
	case "WW":
		_, week := instant.ISOWeek()
		return fmt.Sprintf("%02d", week), true
	case "MM":
		return fmt.Sprintf("%02d", int(instant.Month())), true
	case "YYYY":
		return strconv.Itoa(instant.Year()), true
	}
	return "", false
}

// parquetEpochTime is the time the writer makes of an int64 under a granularity: that many seconds after the epoch,
// with the year kept within 1 to 9999 the way typeutils.ReformatDate keeps it (a year before 1 is the epoch start, a
// year after 9999 is moved back to 9999). The writer runs in a UTC container, so the year is the UTC one.
func parquetEpochTime(seconds int64) time.Time {
	parsed := time.Unix(seconds, 0).UTC()
	if parsed.Year() < 1 {
		return time.Unix(0, 0).UTC()
	}
	if parsed.Year() > 9999 {
		return parsed.AddDate(-(parsed.Year() - 9999), 0, 0)
	}
	return parsed
}

// parquetPartitionCell is the value a row holds in the column of one partition group.
type parquetPartitionCell struct {
	null    bool
	text    string    // the stored value as text, to tell two values apart
	instant time.Time // the stored value as an instant, when the column is a timestamp or a date
	timed   bool

	// unit is the precision the instant is stored at: a folder name parsed back to a time must lie within it.
	unit  time.Duration
	name  string // the folder the writer names from the value as it is, when named
	named bool

	// Under a granularity the writer first turns the value into a time (destination/parquet/parquet.go,
	// getPartitionedFilePath, through typeutils.ReformatDate). An int64 becomes that many seconds after the epoch, so
	// seconds holds it when epoch is set. An int32, a float, a double, a boolean or a decimal does not convert, so
	// the writer names the folder from the value as it is: raw is set when name is that folder. A text or bytes
	// value may or may not parse as a time, so neither is set for it.
	seconds int64
	epoch   bool
	raw     bool
}

// parquetPartitionColumn reads one partition column out of a row.
type parquetPartitionColumn struct {
	index int // the leaf column index; -1 when the file has no such column, which reads as null
	// dataField is set for a file synced with normalization off, which has no source columns: index is then the leaf
	// index of "data", and the value is this field of the row's JSON (the writer partitions on the source row, so the
	// name as written, then the reformatted name).
	dataField string
	instant   func(parquet.Value) (time.Time, bool)
	unit      time.Duration // the precision of instant

	// name is the folder the writer gives the value when it partitions on it as it is (fmt "%v", base64 for bytes,
	// a decimal at the column's scale). It is nil for a timestamp and a date, whose folder name is parsed back to a
	// time instead (see parquetFolderTime).
	name func(parquet.Value) string

	// epoch: an integer stored as INT64, which a granularity reads as seconds after the epoch. raw: a value a
	// granularity cannot turn into a time, named as it is (see parquetPartitionCell).
	epoch bool
	raw   bool
}

// parquetAsIsName is the folder-name function of a column stored with the given physical and logical type, nil
// when the stored value does not give the writer's text (see parquetPartitionColumn.name).
func parquetAsIsName(kind parquet.Kind, logical *format.LogicalType) func(parquet.Value) string {
	plain := logical == nil
	if logical != nil && logical.Decimal != nil {
		return parquetDecimalName(kind, logical.Decimal.Scale)
	}
	switch kind {
	case parquet.Boolean:
		if plain {
			return func(value parquet.Value) string { return strconv.FormatBool(value.Boolean()) }
		}
	case parquet.Int32:
		if plain || logical.Integer != nil {
			return func(value parquet.Value) string { return strconv.FormatInt(int64(value.Int32()), 10) }
		}
	case parquet.Int64:
		if plain || logical.Integer != nil {
			return func(value parquet.Value) string { return strconv.FormatInt(value.Int64(), 10) }
		}
	case parquet.Float:
		if plain {
			return func(value parquet.Value) string { return fmt.Sprintf("%v", value.Float()) }
		}
	case parquet.Double:
		if plain {
			return func(value parquet.Value) string { return fmt.Sprintf("%v", value.Double()) }
		}
	case parquet.ByteArray, parquet.FixedLenByteArray:
		if plain {
			return func(value parquet.Value) string {
				return url.QueryEscape(base64.StdEncoding.EncodeToString(value.ByteArray()))
			}
		}
		if kind == parquet.ByteArray && logical.UTF8 != nil {
			return func(value parquet.Value) string { return string(value.ByteArray()) }
		}
	}
	return nil
}

// parquetDecimalName is the folder-name function of a decimal column. The writer types a decimal to the column's
// scale and names the folder with its text, every digit of the scale included (typeutils.Decimal.String), which is
// the stored unscaled integer printed at the scale. nil for a physical type a decimal is not stored as.
func parquetDecimalName(kind parquet.Kind, scale int32) func(parquet.Value) string {
	var unscaled func(parquet.Value) *big.Int
	switch kind {
	case parquet.Int32:
		unscaled = func(value parquet.Value) *big.Int { return big.NewInt(int64(value.Int32())) }
	case parquet.Int64:
		unscaled = func(value parquet.Value) *big.Int { return big.NewInt(value.Int64()) }
	case parquet.ByteArray, parquet.FixedLenByteArray:
		// big-endian two's complement
		unscaled = func(value parquet.Value) *big.Int {
			b := value.ByteArray()
			n := new(big.Int).SetBytes(b)
			if len(b) > 0 && b[0]&0x80 != 0 {
				// minus 2^(8*len(b)): a 1 byte followed by len(b) zero bytes
				n.Sub(n, new(big.Int).SetBytes(append([]byte{1}, make([]byte, len(b))...)))
			}
			return n
		}
	default:
		return nil
	}
	return func(value parquet.Value) string { return parquetDecimalText(unscaled(value), scale) }
}

// parquetDecimalText prints an unscaled integer at a scale, every digit of the scale included. It is the writer's
// typeutils.DecimalText.
func parquetDecimalText(unscaled *big.Int, scale int32) string {
	digits := new(big.Int).Abs(unscaled).String()
	if scale > 0 {
		digits = strings.Repeat("0", max(int(scale)+1-len(digits), 0)) + digits
		digits = digits[:len(digits)-int(scale)] + "." + digits[len(digits)-int(scale):]
	}
	if unscaled.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// parquetPartitionColumnOf finds a partition group's column in a file. The writer resolves the regex's column
// name to the destination name, so the reformatted name is looked up first and the name as written second.
func parquetPartitionColumnOf(schema *parquet.Schema, group *parquetPartitionGroup) parquetPartitionColumn {
	name := group.Column
	if name == parquetNowColumn {
		name = parquetOlakeTimestamp
	}
	leaf, found := schema.Lookup(Reformat(name))
	if !found {
		leaf, found = schema.Lookup(name)
	}
	if !found {
		if data, hasData := schema.Lookup(parquetDataColumn); hasData {
			return parquetPartitionColumn{index: data.ColumnIndex, dataField: name}
		}
		return parquetPartitionColumn{index: -1}
	}
	column := parquetPartitionColumn{index: leaf.ColumnIndex}
	logical := leaf.Node.Type().LogicalType()
	column.name = parquetAsIsName(leaf.Node.Type().Kind(), logical)
	integer := logical == nil || logical.Integer != nil
	switch kind := leaf.Node.Type().Kind(); {
	case kind == parquet.Int64 && integer:
		column.epoch = true
	case kind == parquet.Int32 && integer, kind == parquet.Float || kind == parquet.Double || kind == parquet.Boolean,
		logical != nil && logical.Decimal != nil:
		column.raw = column.name != nil
	}
	switch kind := leaf.Node.Type().Kind(); {
	case logical != nil && logical.Timestamp != nil && kind == parquet.Int64:
		unit := logical.Timestamp.Unit
		switch {
		case unit.Millis != nil:
			column.unit = time.Millisecond
		case unit.Micros != nil:
			column.unit = time.Microsecond
		default:
			column.unit = time.Nanosecond
		}
		column.instant = func(value parquet.Value) (time.Time, bool) {
			switch {
			case unit.Millis != nil:
				return time.UnixMilli(value.Int64()), true
			case unit.Micros != nil:
				return time.UnixMicro(value.Int64()), true
			case unit.Nanos != nil:
				return time.Unix(0, value.Int64()), true
			}
			return time.Time{}, false
		}
	case logical != nil && logical.Date != nil && kind == parquet.Int32:
		// the writer's value is a time, which may lie anywhere in the stored day
		column.unit = 24 * time.Hour
		column.instant = func(value parquet.Value) (time.Time, bool) {
			return time.Unix(int64(value.Int32())*86400, 0), true
		}
	}
	return column
}

// readParquetPartitionCells reads, for every row of a file, the value of each partition group's column.
func readParquetPartitionCells(file *parquet.File, groups []*parquetPartitionGroup) ([][]parquetPartitionCell, error) {
	columns := make([]parquetPartitionColumn, len(groups))
	for i, group := range groups {
		columns[i] = parquetPartitionColumnOf(file.Schema(), group)
	}
	var cells [][]parquetPartitionCell
	buffer := make([]parquet.Row, 256)
	for _, rowGroup := range file.RowGroups() {
		rows := rowGroup.Rows()
		for {
			n, err := rows.ReadRows(buffer)
			for _, row := range buffer[:n] {
				rowCells := make([]parquetPartitionCell, len(groups))
				for i := range rowCells {
					rowCells[i].null = true
				}
				for _, value := range row {
					for i, column := range columns {
						if value.Column() != column.index || value.IsNull() {
							continue
						}
						if column.dataField != "" {
							cell, err := parquetDataCell(value.ByteArray(), column.dataField)
							if err != nil {
								_ = rows.Close()
								return nil, err
							}
							rowCells[i] = cell
							continue
						}
						cell := parquetPartitionCell{text: value.String()}
						if column.instant != nil {
							cell.instant, cell.timed = column.instant(value)
							cell.unit = column.unit
						}
						if column.name != nil {
							cell.name, cell.named = column.name(value), true
						}
						if column.epoch {
							cell.seconds, cell.epoch = value.Int64(), true
						}
						cell.raw = column.raw
						rowCells[i] = cell
					}
				}
				cells = append(cells, rowCells)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return cells, nil
}

// parquetDataCell is the cell of a partition column that is a field of a row's "data" JSON (normalization off). The
// writer names the folder from the source value, which the JSON keeps only in JSON's types, so the cell says no more
// than the JSON can prove:
//   - a missing or null field is null: the row is in the group's default folder;
//   - a whole number is named by its digits and a boolean by true or false, as the writer prints them;
//   - any other value has its JSON text to tell two values apart, and no folder name: the row may be in any folder,
//     but a folder still holds one value.
//
// Under a granularity nothing is named: the JSON does not tell an int64 (seconds after the epoch) from an int32
// (named as it is), nor a time from a text.
func parquetDataCell(data []byte, field string) (parquetPartitionCell, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var row map[string]json.RawMessage
	if err := decoder.Decode(&row); err != nil {
		return parquetPartitionCell{}, fmt.Errorf("the %q column is not a JSON object: %s", parquetDataColumn, err)
	}
	for _, name := range []string{field, Reformat(field)} {
		raw, ok := row[name]
		if !ok {
			continue
		}
		text := strings.TrimSpace(string(raw))
		if text == "null" {
			break
		}
		cell := parquetPartitionCell{text: text}
		if _, err := strconv.ParseInt(text, 10, 64); err == nil || text == "true" || text == "false" {
			cell.name, cell.named = text, true
		}
		return cell, nil
	}
	return parquetPartitionCell{null: true}, nil
}

// checkParquetPartitions is the pure half of VerifyParquetPartitions. objects are a table's data files by their
// key relative to the table folder, and regex the Parquet partition regex the table was synced with. It returns
// what is wrong with the layout, and the groups whose folder name it could not work out.
//
// Without a regex every file must lie in the table folder. With one, every row must lie in the folder its own
// partition columns give:
//   - a row whose column is null is in the group's default folder;
//   - a row under a granularity (YYYY, MM, DD, HH, WW) is in the folder of that part of its own timestamp. On a
//     column that is not stored as a time, the writer reads an int64 as seconds after the epoch, and names an int32,
//     a float, a double, a boolean or a decimal as it is. A text or bytes value is not compared: the row may be in
//     any folder, and the group is returned as unnamed;
//   - a row whose column is partitioned on as it is, is in the folder named after its value, and that folder
//     holds no other value of the column. A timestamp or a date is compared as an instant, not by name: the writer
//     prints the time in the driver's zone, and the file keeps only a UTC instant (see parquetFolderTime).
func checkParquetPartitions(objects []parquetObject, regex string) (failures, unnamed []string, err error) {
	parts := parseParquetPartitionRegex(regex)
	var groups []*parquetPartitionGroup
	for _, part := range parts {
		if part.group != nil {
			groups = append(groups, part.group)
		}
	}

	// one line per kind of failure, with the first example of it
	seen := map[string]bool{}
	fail := func(kind, example string) {
		if !seen[kind] {
			seen[kind] = true
			failures = append(failures, kind+": "+example)
		}
	}
	unnamedGroups := map[string]bool{}
	valuesOfFolder := map[string]string{} // folder -> the values of the columns partitioned on as they are
	for _, object := range objects {
		folder := path.Dir(object.key)
		if folder == "." {
			folder = ""
		}
		// a regex without groups is one folder for every row, and no regex is the table folder
		cells := [][]parquetPartitionCell{nil}
		if len(groups) > 0 {
			file, err := parquet.OpenFile(bytes.NewReader(object.data), int64(len(object.data)))
			if err != nil {
				return nil, nil, fmt.Errorf("failed to open %s: %s", object.key, err)
			}
			if cells, err = readParquetPartitionCells(file, groups); err != nil {
				return nil, nil, fmt.Errorf("failed to read the partition columns of %s: %s", object.key, err)
			}
		}
		for _, rowCells := range cells {
			pattern, values, times := parquetFolderPattern(parts, rowCells, unnamedGroups)
			matcher, err := regexp.Compile(pattern)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to build the folder pattern of %s: %s", object.key, err)
			}
			match := matcher.FindStringSubmatch(parquetFolderPath(folder))
			if match == nil {
				if len(groups) == 0 && regex == "" {
					fail("a file outside the table folder of an unpartitioned table", object.key)
				} else {
					fail(fmt.Sprintf("a row in a folder its partition columns do not give under %q", regex),
						fmt.Sprintf("%s (expected a folder matching %s)", object.key, pattern))
				}
			}
			// a time partitioned on as it is: the folder name, parsed back, must be the row's own instant
			for i, want := range times {
				if match == nil {
					break
				}
				name := match[i+1]
				got, ok := parquetFolderTime(name)
				switch {
				case !ok:
					fail(fmt.Sprintf("a row of a time column in a folder whose name is not a time under %q", regex),
						fmt.Sprintf("%s (folder %q, value %s)", object.key, name, want.instant.UTC().Format(time.RFC3339Nano)))
				case got.Sub(want.instant).Abs() >= want.unit:
					fail(fmt.Sprintf("a row in the folder of another time under %q", regex),
						fmt.Sprintf("%s (folder %q, value %s)", object.key, name, want.instant.UTC().Format(time.RFC3339Nano)))
				}
			}
			if values == "" {
				continue
			}
			if seen, ok := valuesOfFolder[folder]; !ok {
				valuesOfFolder[folder] = values
			} else if seen != values {
				fail("a folder holding two values of a column partitioned on as it is", fmt.Sprintf("%q: %s and %s", folder, seen, values))
			}
		}
	}
	return failures, slices.Sorted(maps.Keys(unnamedGroups)), nil
}

// parquetFolderPath is a folder relative to the table folder in the form parquetFolderPattern matches: "" for the
// table folder itself, "/a/b" for a/b.
func parquetFolderPath(folder string) string {
	if folder == "" {
		return ""
	}
	return "/" + folder
}

// parquetAnyFolder stands, in a folder path being built, for a folder name that is not worked out.
const parquetAnyFolder = "\x00any\x00"

// parquetTimeFolder stands, in a folder path being built, for the folder of a time partitioned on as it is, whose
// name is captured and parsed back (see parquetFolderTime). Go's text of a time holds no slash.
const parquetTimeFolder = "\x00time\x00"

// parquetFolderInstant is the instant a parquetTimeFolder's name must parse back to, within unit.
type parquetFolderInstant struct {
	instant time.Time
	unit    time.Duration
}

// parquetFolderPattern is the folder one row belongs in, as a regular expression over parquetFolderPath, the
// values the row holds in the columns partitioned on as they are, and the instant of each time folder the pattern
// captures, in order. It builds the path the way the writer does: every group replaced by its folder name, then
// joined with the table folder, and the join cleans the path, so an empty name gives no folder. A name that is not
// worked out matches any text of at least one character, and its group is added to unnamed.
func parquetFolderPattern(parts []parquetPartitionPart, cells []parquetPartitionCell, unnamed map[string]bool) (pattern, values string, times []parquetFolderInstant) {
	var folder strings.Builder
	var asIs []string
	groupIndex := 0
	for _, part := range parts {
		if part.group == nil {
			folder.WriteString(part.literal)
			continue
		}
		cell := cells[groupIndex]
		groupIndex++
		asItIs := part.group.Granularity == ""
		if asItIs {
			asIs = append(asIs, fmt.Sprintf("%s=%s", part.group.Column, Ternary(cell.null, "null", strconv.Quote(cell.text)).(string)))
		}
		switch {
		case cell.null:
			folder.WriteString(part.group.Default)
		case asItIs && cell.named:
			folder.WriteString(cell.name)
		case asItIs && cell.timed:
			folder.WriteString(parquetTimeFolder)
			times = append(times, parquetFolderInstant{instant: cell.instant, unit: cell.unit})
		case asItIs:
			folder.WriteString(parquetAnyFolder)
		default:
			name, known := "", false
			switch {
			case cell.timed:
				name, known = parquetGranularityValue(part.group.Granularity, cell.instant)
			case cell.epoch:
				// the writer reads an int64 as seconds after the epoch
				name, known = parquetGranularityValue(part.group.Granularity, parquetEpochTime(cell.seconds))
			case cell.raw:
				// the value does not convert to a time, so the writer names the folder from it as it is; a
				// granularity it does not know leaves the value as it is too
				name, known = cell.name, true
			}
			if !known {
				// a text or bytes value, or a granularity the writer does not know: the name is not worked out
				unnamed[fmt.Sprintf("{%s,%s}", part.group.Column, part.group.Granularity)] = true
				name = parquetAnyFolder
			}
			folder.WriteString(name)
		}
	}
	cleaned := path.Clean("/" + folder.String())
	if cleaned == "/" {
		cleaned = ""
	}
	pattern = regexp.QuoteMeta(cleaned)
	pattern = strings.ReplaceAll(pattern, regexp.QuoteMeta(parquetAnyFolder), ".+")
	pattern = strings.ReplaceAll(pattern, regexp.QuoteMeta(parquetTimeFolder), "([^/]+)")
	return "^" + pattern + "$", strings.Join(asIs, ", "), times
}

// parquetGoTimeLayout is the start of Go's text of a time (time.Time.String), which the writer names the folder of a
// time partitioned on as it is with: "2006-01-02 15:04:05.999999999 -0700 MST". The zone's name after the offset
// is left out, as it may be an abbreviation or the offset again; a monotonic clock reading after it is too.
const parquetGoTimeLayout = "2006-01-02 15:04:05.999999999 -0700"

// parquetFolderTime parses a folder name the writer gave a time back to that time. ok is false for a name that is
// not Go's text of a time.
func parquetFolderTime(name string) (instant time.Time, ok bool) {
	fields := strings.Fields(name)
	if len(fields) < 3 {
		return time.Time{}, false
	}
	instant, err := time.Parse(parquetGoTimeLayout, strings.Join(fields[:3], " "))
	return instant, err == nil
}

// VerifyParquetPartitions checks that a table's Parquet data files lie where its partition regex puts them (see
// checkParquetPartitions). regex is the regex in the Parquet form, the one the sync ran with; "" is an
// unpartitioned table. A table with no data files passes: a sync that wrote no rows wrote no folder.
//
// expectedFolders is how many partition folders the data files must be spread over; 0 leaves the count unchecked.
// The folder check alone passes when every row lands in one folder, so the count is what shows the rows were
// split. The count found is logged either way, which is where an expected number is read from.
func VerifyParquetPartitions(ctx context.Context, t *testing.T, parquetDB, tableName, regex string, expectedFolders int) {
	t.Helper()
	client, err := NewMinIOClient()
	require.NoError(t, err, "failed to create the MinIO client")
	keys, err := ParquetTableObjects(ctx, client, parquetDB, tableName)
	require.NoErrorf(t, err, "failed to list the objects of %s/%s", parquetDB, tableName)

	var objects []parquetObject
	folders := map[string]bool{}
	for _, key := range keys {
		// a data file is a .parquet object that is not staged under _olake_2pc
		if !strings.HasSuffix(key, ".parquet") || strings.HasPrefix(key, parquetStagingPrefix) {
			continue
		}
		data, err := ReadParquetTableObject(ctx, client, parquetDB, tableName, key)
		require.NoErrorf(t, err, "failed to read %s/%s/%s", parquetDB, tableName, key)
		objects = append(objects, parquetObject{key: key, data: data})
		folders[path.Dir(key)] = true
	}
	failures, unnamed, err := checkParquetPartitions(objects, regex)
	require.NoErrorf(t, err, "failed to check the partition folders of %s/%s", parquetDB, tableName)
	require.Emptyf(t, failures, "%s/%s is not partitioned the way its partition regex %q says:\n%s",
		parquetDB, tableName, regex, strings.Join(failures, "\n"))
	if len(unnamed) > 0 {
		t.Logf("Partition folders of %s/%s: the folder name of %s was not compared, its column is not stored as a time, or its granularity is unknown",
			parquetDB, tableName, strings.Join(unnamed, ", "))
	}
	if expectedFolders > 0 {
		require.Lenf(t, folders, expectedFolders, "%s/%s under %q: the data files are in %d partition folders, expected %d: %s",
			parquetDB, tableName, regex, len(folders), expectedFolders, strings.Join(slices.Sorted(maps.Keys(folders)), ", "))
	}
	t.Logf("Verified the partition folders of %s/%s against %q: %d data files in %d folders", parquetDB, tableName, regex, len(objects), len(folders))
}
