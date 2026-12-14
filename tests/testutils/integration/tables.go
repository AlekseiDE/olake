package integration

import "github.com/datazip-inc/olake/tests/testutils"

// SelectAllTables keeps every table of the handler selected in the catalog, each with its own
// settings. A driver suite outside this package uses it, so its selection follows the same settings
// as the harness's.
func (th *TestHandler) SelectAllTables() error {
	return th.selectTablesWith(th.tables(), false)
}

// selectTablesWith keeps only the given tables selected in the catalog, each with its own settings
// (see testutils.TableSpec.StreamSettings). It is one edit for all the tables, because a selection replaces the
// previous one. With unpartitioned set, every table is selected with no partition regex and no
// filter config and keeps only its excluded columns, for a sync that must land each table in one
// writer, unfiltered.
func (th *TestHandler) selectTablesWith(specs []testutils.TableSpec, unpartitioned bool) error {
	selections := make([]testutils.StreamSelection, 0, len(specs))
	for _, spec := range specs {
		settings := spec.StreamSettings
		if unpartitioned {
			settings = testutils.StreamSettings{ExcludedColumns: settings.ExcludedColumns}
		}
		selections = append(selections, testutils.StreamSelection{Name: th.TableName(spec.Key), StreamSettings: settings})
	}
	return testutils.UpdateSelectedStreams(th.TestConfig, th.Namespace, selections)
}
