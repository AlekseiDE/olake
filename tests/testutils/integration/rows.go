package integration

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// RowExpectation is what one verify expects of a table's rows. KeyColumn is the column whose value is a row's key;
// Expected holds one expected row per key.
type RowExpectation struct {
	KeyColumn string
	Expected  testutils.ExpectedRows
}

// match pairs every destination row with its expected row and fails the test unless the destination keys are
// exactly the expected keys (see matchRows). It returns the expected row of each destination row, in the order of
// actual.
func (e RowExpectation) match(t *testing.T, actual []map[string]any, destination string) []map[string]any {
	t.Helper()
	matched, err := e.matchRows(actual, destination)
	require.NoError(t, err)
	return matched
}

// matchRows returns the expected row of each destination row, in the order of actual, or an error when the
// destination keys are not exactly the expected keys: a row without a key column, a row whose key has no expected
// row, two rows with the same key (a row written twice), or an expected key no row has (a row lost).
func (e RowExpectation) matchRows(actual []map[string]any, destination string) ([]map[string]any, error) {
	if e.KeyColumn == "" {
		return nil, fmt.Errorf("the table has no RowKey, so its %s rows cannot be matched to expected rows", destination)
	}

	expected := make(map[string]map[string]any, len(e.Expected))
	for key, row := range e.Expected {
		spelled := testutils.KeyString(key)
		if _, taken := expected[spelled]; taken {
			return nil, fmt.Errorf("two expected rows have the key %s", spelled)
		}
		expected[spelled] = row
	}

	matched := make([]map[string]any, len(actual))
	seenAt := make(map[string]int, len(actual))
	for rowIdx, row := range actual {
		key, err := e.rowKey(row)
		if err != nil {
			return nil, fmt.Errorf("row %d: the %s row %w", rowIdx, destination, err)
		}
		if first, duplicate := seenAt[key]; duplicate {
			return nil, fmt.Errorf("row %d: the %s rows %d and %d have the same key %s = %s: a row was written twice",
				rowIdx, destination, first, rowIdx, e.KeyColumn, key)
		}
		seenAt[key] = rowIdx
		expectedRow, ok := expected[key]
		if !ok {
			return nil, fmt.Errorf("row %d: the %s row with key %s = %s is not expected; expected keys %s",
				rowIdx, destination, e.KeyColumn, key, strings.Join(e.Expected.KeyNames(), ", "))
		}
		matched[rowIdx] = expectedRow
	}

	var missing []string
	for key := range expected {
		if _, ok := seenAt[key]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return nil, fmt.Errorf("the %s table is missing the expected rows with key %s = %s (got %d rows, expected %d)",
			destination, e.KeyColumn, strings.Join(missing, ", "), len(actual), len(expected))
	}
	return matched, nil
}

// rowKey is the key of a destination row, spelled as testutils.KeyString spells the expected keys.
func (e RowExpectation) rowKey(actual map[string]any) (string, error) {
	value, ok := actual[e.KeyColumn]
	if !ok {
		return "", fmt.Errorf("has no key column %q", e.KeyColumn)
	}
	return testutils.KeyString(value), nil
}
