package integration

import "github.com/datazip-inc/olake/tests/testutils"

// SelectTablesWith keeps only the given tables selected in the catalog, each with its own settings
// (see testutils.TableSpec.StreamSettings). It is one edit for all the tables, because a selection replaces the
// previous one. With unpartitioned set, every table is selected with no partition regex and no
// filter config and keeps only its excluded columns, for a sync that must land each table in one
// writer, unfiltered. destinationType is the destination the next syncs run against, "iceberg" or "parquet": each
// table is selected with its partition regex for that destination.
func (th *TestHandler) SelectTablesWith(specs []testutils.TableSpec, unpartitioned bool, destinationType string) error {
	selections := make([]testutils.StreamSelection, 0, len(specs))
	for _, spec := range specs {
		settings := spec.StreamSettings
		regex := settings.DestinationPartitionRegex(destinationType)
		if unpartitioned {
			settings, regex = testutils.StreamSettings{ExcludedColumns: settings.ExcludedColumns}, ""
		}
		selections = append(selections, testutils.StreamSelection{Name: th.TableName(spec.TableKey), PartitionRegex: regex, StreamSettings: settings})
	}
	return testutils.UpdateSelectedStreams(th.TestConfig, th.Namespace, selections)
}
