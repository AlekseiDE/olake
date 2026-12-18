package testutils

import (
	"fmt"
	"maps"
	"math"
	"reflect"
	"sort"
	"strconv"
)

// ExpectedRows is what a verify expects of the rows of a table: a map from a row's key (the value of the table's
// RowKey column) to the row expected for it, so row 1 is checked against row 1 and never against row 2. There is no
// default entry. A verify reads the destination rows of one op type and requires their keys to be exactly the keys
// of the map: a destination row whose key has no entry, two rows with the same key, or an entry no row has all fail
// the verify. Rows are checked on the columns their expected row names.
type ExpectedRows map[any]map[string]any

// Operation names a source operation, as ExecuteQuery takes it ("add", "insert", "update", ...). It keys
// TableSpec.ExpectedRowsByOperation.
type Operation string

// RowsOf builds one expected row per key: a copy of base, then each override applied to the copy in order. An
// override changes what one row expects beyond the base, such as its cursor value.
func RowsOf(base map[string]any, keys []any, overrides ...func(key any, row map[string]any)) ExpectedRows {
	rows := make(ExpectedRows, len(keys))
	for _, key := range keys {
		row := maps.Clone(base)
		for _, override := range overrides {
			override(key, row)
		}
		rows[key] = row
	}
	return rows
}

// Keys lists the integers from first to last, both included, as row keys.
func Keys(first, last int) []any {
	keys := make([]any, 0, last-first+1)
	for key := first; key <= last; key++ {
		keys = append(keys, key)
	}
	return keys
}

// Merge returns the rows of e and other together. Where both have a key, other's row wins. Neither map changes.
func (e ExpectedRows) Merge(other ExpectedRows) ExpectedRows {
	if e == nil && other == nil {
		return nil
	}
	rows := make(ExpectedRows, len(e)+len(other))
	maps.Copy(rows, e)
	maps.Copy(rows, other)
	return rows
}

// HasColumn reports whether any expected row names the column.
func (e ExpectedRows) HasColumn(name string) bool {
	for _, row := range e {
		if _, found := row[name]; found {
			return true
		}
	}
	return false
}

// KeyNames lists the keys as KeyString spells them, in order.
func (e ExpectedRows) KeyNames() []string {
	names := make([]string, 0, len(e))
	for key := range e {
		names = append(names, KeyString(key))
	}
	sort.Strings(names)
	return names
}

// KeyString spells a key value so that the same key compares equal whatever its Go type: integers by value whatever
// their width or sign (the destination returns an INT column as int32 and a BIGINT one as int64), a whole-number
// float as that integer (Oracle's NUMBER and the CSV ids come back as doubles), and anything else as fmt prints it.
func KeyString(value any) string {
	if number, ok := asInt64(value); ok {
		return strconv.FormatInt(number, 10)
	}
	return fmt.Sprint(value)
}

func asInt64(value any) (int64, bool) {
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return reflected.Int(), true
	case reflect.Float32, reflect.Float64:
		if f := reflected.Float(); f == math.Trunc(f) && math.Abs(f) < 1<<53 {
			return int64(f), true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if reflected.Uint() > math.MaxInt64 {
			return 0, false
		}
		//nolint:gosec // G115: checked against MaxInt64 above
		return int64(reflected.Uint()), true
	}
	return 0, false
}
