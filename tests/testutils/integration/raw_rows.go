package integration

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// rawDataColumn is the column a stream synced with normalization off keeps each source row in, as JSON text
// (constants.StringifiedData in the root module, which this module cannot import).
const rawDataColumn = "data"

// matchNonNormalizedRows is RowExpectation.match for a table synced with normalization off: the key column is read
// from the row's "data" JSON when it is not a column.
func (e RowExpectation) matchNonNormalizedRows(t *testing.T, actual []map[string]any, destination string) []map[string]any {
	t.Helper()
	expanded, err := rawRows(actual, destination)
	require.NoError(t, err)
	return e.match(t, expanded, destination)
}

// rawRows are the rows of a table synced with normalization off in the form the row expectation matches: each
// row's own columns, and beside them the fields of its "data" JSON, under the source name and under the destination
// name (testutils.Reformat). A column wins over a field of the same name: Iceberg keeps the partition columns as
// columns, with the destination's types. A whole number is an int64, any other number a float64.
func rawRows(rows []map[string]any, destination string) ([]map[string]any, error) {
	expanded := make([]map[string]any, len(rows))
	for rowIdx, row := range rows {
		text, ok := row[rawDataColumn].(string)
		if !ok {
			return nil, fmt.Errorf("row %d: the %s row has no %q text column, which a stream synced with normalization off keeps its source row in (got %T)",
				rowIdx, destination, rawDataColumn, row[rawDataColumn])
		}
		decoder := json.NewDecoder(strings.NewReader(text))
		decoder.UseNumber()
		var fields map[string]any
		if err := decoder.Decode(&fields); err != nil {
			return nil, fmt.Errorf("row %d: the %q column of the %s row is not a JSON object: %s", rowIdx, rawDataColumn, destination, err)
		}
		expanded[rowIdx] = make(map[string]any, len(row)+2*len(fields))
		for name, value := range fields {
			if number, isNumber := value.(json.Number); isNumber {
				if whole, err := number.Int64(); err == nil {
					value = whole
				} else if fraction, err := number.Float64(); err == nil {
					value = fraction
				}
			}
			expanded[rowIdx][name] = value
			expanded[rowIdx][testutils.Reformat(name)] = value
		}
		for column, value := range row {
			expanded[rowIdx][column] = value
		}
	}
	return expanded, nil
}

// rawSchemaFailures checks the schema of a table synced with normalization off: the "data" column is there, and no
// source column is a column, except the ones named in kept (the Iceberg partition columns). It returns what is
// wrong, one line per column.
func rawSchemaFailures(schema map[string]string, sourceColumns map[string]string, kept map[string]bool) []string {
	var failures []string
	if _, ok := schema[rawDataColumn]; !ok {
		failures = append(failures, fmt.Sprintf("the %q column is missing", rawDataColumn))
	}
	for column := range sourceColumns {
		_, found := schema[column]
		switch {
		case kept[column] && !found:
			failures = append(failures, fmt.Sprintf("the partition column %s is missing", column))
		case !kept[column] && found && column != rawDataColumn:
			failures = append(failures, fmt.Sprintf("the source column %s is a column of the table", column))
		}
	}
	return failures
}
