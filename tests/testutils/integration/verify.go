package integration

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/apache/spark-connect-go/v35/spark/sql/types"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// requireExpectations fails a verification that has nothing to assert.
func requireExpectations(t *testing.T, datatypeSchema, defaultCDCColumnsSchema map[string]string, schema testutils.ExpectedRows, opSymbol, driver string, isCDC bool) {
	t.Helper()
	require.NotEmpty(t, datatypeSchema, "the %s suite passed no destination datatype schema; set DestinationDataTypeSchema, or UpdatedDestinationDataTypeSchema for a sync whose schema evolved", driver)
	if opSymbol != "d" {
		require.NotEmpty(t, schema, "the %s suite passed no expected rows for op %q; set the table's ExpectedRowsByOperation entry for the operation this sync step ran", driver, opSymbol)
	}
	if isCDC {
		require.NotEmpty(t, defaultCDCColumnsSchema, "the %s suite passed no CDC columns schema; set DefaultCDCColumnsSchema", driver)
	}
}

// verifyIcebergTableSkipped fails unless Iceberg has no table tableName in icebergDB, as it is when the sync skipped
// its stream (testutils.TableSpec.ExpectSkipped). A scenario drops its Iceberg tables only before its first step, so
// a table any step wrote fails every later step's check. The Iceberg writer creates icebergDB on its first write, so
// when no stream wrote anything the namespace does not exist: that is the absence the check wants. Other Spark errors
// are retried like VerifyIcebergSync's (transient catalog failures), and fail the check only when they persist.
func verifyIcebergTableSkipped(ctx context.Context, t *testing.T, spark sql.SparkSession, icebergDB, tableName string) {
	t.Helper()
	query := fmt.Sprintf("SHOW TABLES IN %s.%s LIKE '%s'", testutils.IcebergCatalog, icebergDB, tableName)
	t.Logf("Executing query: %s", query)
	const maxRetries = 20
	var err error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		var frame sql.DataFrame
		frame, err = spark.Sql(ctx, query)
		var tables []types.Row
		if err == nil {
			tables, err = frame.Collect(ctx)
		}
		if err == nil {
			require.Empty(t, tables, "the sync must skip the stream of %s, but Iceberg has the table", tableName)
			return
		}
		// Spark's error for a namespace that does not exist
		// (org.apache.iceberg.exceptions.NoSuchNamespaceException, "Namespace does not exist: <name>")
		message := err.Error()
		if strings.Contains(message, "NoSuchNamespaceException") || strings.Contains(message, "Namespace does not exist") || strings.Contains(message, "SCHEMA_NOT_FOUND") {
			t.Logf("Verified the stream of %s was skipped: namespace %s does not exist", tableName, icebergDB)
			return
		}
		if attempt < maxRetries {
			t.Logf("Attempt %d/%d: failed to list the Iceberg tables of %s, retrying in 5s: %v", attempt, maxRetries, icebergDB, err)
			time.Sleep(5 * time.Second)
		}
	}
	require.NoError(t, err, "failed to list the Iceberg tables of %s after %d attempts", icebergDB, maxRetries)
}

// verifyParquetTableSkipped fails unless Parquet has no data file of tableName in parquetDB, as it is when the sync
// skipped its stream (testutils.TableSpec.ExpectSkipped): testutils.CreateParquetView then returns its PATH_NOT_FOUND
// error, the same one the delete check of VerifyParquetSync accepts. A scenario deletes the Parquet data files before
// every step, so each step's check covers that step's sync. Any other error is retried like VerifyParquetSync's
// (transient MinIO or Spark failures), and fails the check only when it persists.
func verifyParquetTableSkipped(ctx context.Context, t *testing.T, spark sql.SparkSession, parquetDB, tableName string) {
	t.Helper()
	const maxRetries = 3
	var err error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		viewName := fmt.Sprintf("`%s_view_%d`", tableName, time.Now().UnixNano())
		err = testutils.CreateParquetView(ctx, t, spark, viewName, parquetDB, tableName)
		require.NotNil(t, err, "the sync must skip the stream of %s, but Parquet has its data files", tableName)
		if strings.Contains(err.Error(), "PATH_NOT_FOUND") {
			return
		}
		if attempt < maxRetries {
			t.Logf("Attempt %d/%d: failed to list the Parquet files of %s, retrying in 2s: %v", attempt, maxRetries, tableName, err)
			time.Sleep(2 * time.Second)
		}
	}
	require.NoError(t, err, "failed to list the Parquet files of %s after %d attempts", tableName, maxRetries)
}

// TODO: Refactor parsing logic into a reusable utility functions
// verifyIcebergSync verifies that data was correctly synchronized to Iceberg.
//
// settings are the stream's settings the table was synced with: its Iceberg partition regex, its excluded columns and
// its normalization. With normalization off, the table holds the olake columns, its partition columns and
// each source row as JSON in "data": the rows are matched by the key read from that JSON, the values of the columns
// the table does keep are compared, no other source column may be a column, and the partition checks stay the same.
//
// expectSkipped says the sync skipped the table's stream (testutils.TableSpec.ExpectSkipped): the only check is then
// that Iceberg has no such table.
func VerifyIcebergSync(t *testing.T, tableName, icebergDB string, datatypeSchema, typeMapping map[string]string, defaultCDCColumnsSchema map[string]string, rows RowExpectation, opSymbol, driver string, isCDC, expectSkipped bool, settings testutils.StreamSettings) {
	t.Helper()
	ctx := t.Context()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server")
	// a table whose stream the sync skips has nothing to verify but that it is not in the destination
	if expectSkipped {
		verifyIcebergTableSkipped(ctx, t, spark, icebergDB, tableName)
		return
	}
	partitionRegex, excludedColumns, normalized := settings.IcebergPartitionRegex, settings.ExcludedColumns, settings.NormalizationEnabled()
	requireExpectations(t, datatypeSchema, defaultCDCColumnsSchema, rows.Expected, opSymbol, driver, isCDC)

	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, icebergDB, tableName)
	// The shared session caches table snapshots, so refresh to see the rows the sync just committed.
	// Non-fatal: on a first sync the table may not exist yet, which the retry loop below handles.
	refreshTable(ctx, t, spark, fullTableName)
	selectQuery := fmt.Sprintf(
		"SELECT * FROM %s WHERE _op_type = '%s'",
		fullTableName, opSymbol,
	)
	// Kafka append keeps _op_type 'c'. Upsert writes c (first insert, Iceberg rewrite), u, or d.
	// col_included appears only on evolved/update rows.
	if driver == string(constants.Kafka) {
		if rows.Expected.HasColumn("col_included") {
			selectQuery += " AND col_included IS NOT NULL"
		}
	}
	t.Logf("Executing query: %s", selectQuery)

	var selectRows []types.Row
	var queryErr error
	maxRetries := 20
	retryDelay := 5 * time.Second

	for attempt := 0; attempt < maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(retryDelay)
		}
		var selectQueryDf sql.DataFrame
		// This is to check if the table exists in destination, as race condition might cause table to not be created yet
		selectQueryDf, queryErr = spark.Sql(ctx, selectQuery)
		if queryErr != nil {
			t.Logf("Query attempt %d failed: %v", attempt+1, queryErr)
			continue
		}

		// To ensure stale data is not being used for verification
		selectRows, queryErr = selectQueryDf.Collect(ctx)
		if queryErr != nil {
			t.Logf("Query attempt %d failed (Collect error): %v", attempt+1, queryErr)
			continue
		}
		if len(selectRows) > 0 {
			queryErr = nil
			break
		}

		// For delete operations, 0 rows is acceptable - exit immediately without retrying
		if opSymbol == "d" {
			queryErr = nil
			t.Logf("Delete verification passed: found 0 rows for _op_type = 'd' (acceptable)")
			break
		}

		// for every type of operation, op symbol will be different, using that to ensure data is not stale
		queryErr = fmt.Errorf("stale data: query succeeded but returned 0 rows for _op_type = '%s'", opSymbol)
		t.Logf("Query attempt %d/%d failed: %v", attempt+1, maxRetries, queryErr)

		// Force Spark to refresh the table metadata from the Iceberg catalog.
		refreshTable(ctx, t, spark, fullTableName)
	}

	require.NoError(t, queryErr, "Failed to collect data rows from Iceberg after %d attempts: %v", maxRetries, queryErr)
	// For delete operations, accept both 0 and 1 row (both are valid outcomes)
	if opSymbol == "d" {
		if len(selectRows) > 0 {
			deletedID := selectRows[0].Value("_olake_id")
			require.NotEmpty(t, deletedID, "Delete verification failed: _olake_id should not be empty")
		}
		t.Logf("Delete verification passed: found %d row(s) for _op_type = 'd'", len(selectRows))
		// the rows left in the table still sit in the partitions of their values
		if partitionRegex != "" {
			_, describeRows := testutils.DescribeSchema(ctx, t, spark, fullTableName)
			if fields := extractPartitionFieldsFromRows(describeRows); len(fields) > 0 {
				verifyIcebergPartitionValues(ctx, t, spark, fullTableName, fields)
			}
		}
		return
	}
	require.NotEmpty(t, selectRows, "No rows returned for _op_type = '%s'", opSymbol)

	destRows := make([]map[string]interface{}, len(selectRows))
	for rowIdx, row := range selectRows {
		destRows[rowIdx] = make(map[string]interface{}, len(row.FieldNames()))
		for _, col := range row.FieldNames() {
			destRows[rowIdx][col] = row.Value(col)
		}
	}
	// every row the sync wrote for this op type is expected, once, and every expected row is there
	var expectedRows []map[string]any
	if normalized {
		expectedRows = rows.match(t, destRows, "Iceberg")
	} else {
		expectedRows = rows.matchNonNormalizedRows(t, destRows, "Iceberg")
	}
	for rowIdx, icebergMap := range destRows {
		for key, expected := range expectedRows[rowIdx] {
			icebergValue, ok := icebergMap[key]
			if !normalized && !ok {
				// not a column: the value is in the row's "data" JSON, in JSON's types, not the destination's
				continue
			}
			require.Truef(t, ok, "Row %d: missing column %q in Iceberg result", rowIdx, key)
			if isNaN(expected) && isNaN(icebergValue) {
				continue
			}
			require.Equal(t, expected, sparkValueOf(expected, icebergValue), "Row %d: mismatch on %q: Iceberg has %#v, expected %#v", rowIdx, key, icebergValue, expected)
		}
		if isCDC {
			for key := range defaultCDCColumnsSchema {
				icebergValue, ok := icebergMap[key]
				require.Truef(t, ok, "Row %d: missing column %q in Iceberg result", rowIdx, key)
				// Kafka offset, partition can be 0, NotEmpty fails for 0 so we check for NotNil instead.
				if key == "_kafka_offset" || key == "_kafka_partition" {
					require.NotNil(t, icebergValue, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, icebergValue)
				} else {
					require.NotEmpty(t, icebergValue, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, icebergValue)
				}
				if key == constants.CdcTimestamp {
					ts, ok := normalizeToTime(icebergValue)
					require.Truef(t, ok, "Row %d: expected %q to be a timestamp, got %T (%#v)", rowIdx, key, icebergValue, icebergValue)
					minAllowed := time.Now().Add(-1 * time.Hour)
					require.Falsef(t, ts.Before(time.Now().Add(-1*time.Hour)), "Row %d: %q is too old: %v, should not be earlier than %v", rowIdx, key, ts, minAllowed)
				}
			}
		}
		if !isCDC && icebergMap[constants.CdcTimestamp] != nil {
			ts, ok := normalizeToTime(icebergMap[constants.CdcTimestamp])
			require.Truef(t, ok, "expected %q to be a timestamp, got %T", constants.CdcTimestamp, icebergMap[constants.CdcTimestamp])
			// Normalize to UTC to keep tests stable across environments (Local vs UTC).
			require.Equal(t, time.Unix(0, 0).UTC(), ts.UTC())
		}
	}
	t.Logf("Verified Iceberg synced data with respect to data synced from source[%s] found equal", driver)

	icebergSchema, describeRows := testutils.DescribeSchema(ctx, t, spark, fullTableName)

	for _, column := range excludedColumns {
		_, ok := icebergSchema[testutils.Reformat(column)]
		require.Falsef(t, ok, "Excluded column %q should not exist in Iceberg schema", column)
	}

	require.NotEmpty(t, typeMapping, "the %s suite declares no type mapping; set Test.TypeMapping", driver)
	// with normalization off only the partition columns are columns; the loop below checks the type of those alone
	partitionColumns := map[string]bool{}
	if !normalized {
		if partitionRegex != "" {
			for _, field := range parseExpectedPartitionFields(t, partitionRegex) {
				partitionColumns[testutils.Reformat(field.Column)] = true
			}
		}
		require.Empty(t, rawSchemaFailures(icebergSchema, datatypeSchema, partitionColumns),
			"%s was synced with normalization off, so its columns are the olake columns, its partition columns and %q", fullTableName, rawDataColumn)
	}
	for col, dbType := range datatypeSchema {
		if !normalized && !partitionColumns[col] {
			continue
		}
		iceType, found := icebergSchema[col]
		require.True(t, found, "Column %s not found in Iceberg schema", col)

		expectedIceType, mapped := typeMapping[dbType]
		require.Truef(t, mapped, "column %s is declared as %q, which the %s suite's TypeMapping does not define; the declared types and the mapping must agree", col, dbType, driver)
		require.Equal(t, sparkTypeOf(expectedIceType), iceType,
			"Data type mismatch for column %s: expected %s, got %s", col, expectedIceType, iceType)
	}
	t.Logf("Verified datatypes in Iceberg after sync")
	if normalized {
		verifyIcebergBinaryTypes(ctx, t, spark, fullTableName, datatypeSchema, typeMapping)
	}
	// Verify datatypes for CDC/default columns as well
	if isCDC {
		for col, expectedIceType := range defaultCDCColumnsSchema {
			iceType, found := icebergSchema[col]
			require.True(t, found, "CDC column %s not found in Iceberg schema", col)

			require.Equal(t, expectedIceType, iceType,
				"CDC data type mismatch for column %s: expected %s, got %s", col, expectedIceType, iceType)
		}
		t.Logf("Verified datatypes for CDC columns in Iceberg after sync")
	}

	// Partition verification using only metadata tables
	if partitionRegex == "" {
		t.Log("No partitionRegex provided, skipping partition verification")
		return
	}
	// The table's partition spec must be the regex's: same fields, in order, each with its transform
	expected := parseExpectedPartitionFields(t, partitionRegex)
	// the writer names each field after the destination column (destination/iceberg/iceberg.go, parsePartitionRegex:
	// SchemaField is the resolved name), while the regex names the source column, which with normalization off must
	// be spelled as the source spells it (an Oracle column in capitals)
	if !settings.UseSourceColumnNames {
		for i := range expected {
			expected[i].Column = testutils.Reformat(expected[i].Column)
		}
	}
	actual := extractPartitionFieldsFromRows(describeRows)
	require.NotEmpty(t, actual, "Partition fields not found in Iceberg metadata")
	require.Equal(t, expected, actual, "Partition spec does not match the regex '%s'", partitionRegex)
	t.Logf("Verified partition spec: %v", actual)
	verifyIcebergPartitionValues(ctx, t, spark, fullTableName, actual)
}

// VerifyIcebergTablesNoDuplicates runs VerifyIcebergNoDuplicates on each named table of icebergDB.
func VerifyIcebergTablesNoDuplicates(ctx context.Context, t *testing.T, tableNames []string, icebergDB, opSymbol string, expectedRowCountByOpType int64) {
	t.Helper()
	for _, tableName := range tableNames {
		VerifyIcebergNoDuplicates(ctx, t, tableName, icebergDB, opSymbol, expectedRowCountByOpType)
	}
}

// VerifyIcebergNoDuplicates asserts that no duplicate _olake_id values exist for the given
// _op_type in the Iceberg table.
func VerifyIcebergNoDuplicates(ctx context.Context, t *testing.T, tableName, icebergDB, opSymbol string, expectedRowCountByOpType int64) {
	t.Helper()

	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server for duplicate check")

	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, icebergDB, tableName)

	// Refresh to get the latest committed Iceberg snapshot.
	refreshTable(ctx, t, spark, fullTableName)

	countQuery := fmt.Sprintf(
		"SELECT COUNT(*) AS total, COUNT(DISTINCT _olake_id) AS distinct_count FROM %s WHERE _op_type = '%s'",
		fullTableName, opSymbol,
	)
	t.Logf("Executing duplicate-check query: %s", countQuery)

	df, err := spark.Sql(ctx, countQuery)
	require.NoError(t, err, "Failed to run duplicate-check COUNT query")

	rows, err := df.Collect(ctx)
	require.NoError(t, err, "Failed to collect duplicate-check COUNT results")
	require.Len(t, rows, 1, "COUNT query must return exactly one row")

	total, ok := rows[0].Value("total").(int64)
	require.True(t, ok, "COUNT(*) value is not int64: %T", rows[0].Value("total"))

	distinct, ok2 := rows[0].Value("distinct_count").(int64)
	require.True(t, ok2, "COUNT(DISTINCT) value is not int64: %T", rows[0].Value("distinct_count"))

	// 1. No duplicates: every row must have a unique _olake_id.
	require.Equal(t, total, distinct,
		"Duplicate rows detected for _op_type='%s': total=%d, distinct=%d. "+
			"Iceberg MERGE INTO did not deduplicate re-synced records.",
		opSymbol, total, distinct)

	// 2. Exact count: when caller specifies an expected row count, enforce it so that both
	//    over-sync (old rows re-processed and inserted again) and under-sync (new rows missed)
	//    are caught.
	if expectedRowCountByOpType > 0 {
		require.Equal(t, expectedRowCountByOpType, distinct,
			"Row count mismatch for _op_type='%s': expected %d distinct rows, got %d. "+
				"Either old rows were re-synced (over-sync) or new rows were missed (under-sync).",
			opSymbol, expectedRowCountByOpType, distinct)
	}

	t.Logf("Duplicate check passed for _op_type='%s': %d rows, all unique by _olake_id (expected %d)",
		opSymbol, distinct, expectedRowCountByOpType)
}

// VerifyParquetSync verifies that data was correctly synchronized to Parquet files in MinIO. settings are the stream's
// settings the table was synced with: its excluded columns, its normalization, and its Parquet partition regex ("" for
// an unpartitioned table), whose folders the data files must lie in.
//
// With normalization off, the files hold the olake columns and each source row as JSON
// in "data": the rows are matched by the key read from that JSON, and no source column may be a column.
//
// expectSkipped says the sync skipped the table's stream (testutils.TableSpec.ExpectSkipped): the only check is then
// that Parquet has no data file of the table.
func VerifyParquetSync(t *testing.T, tableName, parquetDB string, datatypeSchema, typeMapping map[string]string, defaultCDCColumnsSchema map[string]string, rowExpectation RowExpectation, opSymbol, driver string, isCDC, expectSkipped bool, settings testutils.StreamSettings) {
	t.Helper()
	ctx := t.Context()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "Failed to connect to Spark Connect server")
	// a table whose stream the sync skips has nothing to verify but that it is not in the destination
	if expectSkipped {
		verifyParquetTableSkipped(ctx, t, spark, parquetDB, tableName)
		return
	}
	partitionRegex, excludedColumns, normalized := settings.ParquetPartitionRegex, settings.ExcludedColumns, settings.NormalizationEnabled()
	requireExpectations(t, datatypeSchema, defaultCDCColumnsSchema, rowExpectation.Expected, opSymbol, driver, isCDC)

	// The layout first: it reads the files themselves, so it also holds for a sync whose rows the checks below skip.
	testutils.VerifyParquetPartitions(ctx, t, parquetDB, tableName, partitionRegex, 0)

	viewName := fmt.Sprintf("`%s_view_%d`", tableName, time.Now().UnixNano())

	// Retry logic for transient Spark connection issues (e.g., catalog connection pool exhaustion)
	const maxRetries = 3
	for attempt := 1; attempt <= maxRetries; attempt++ {
		err = testutils.CreateParquetView(ctx, t, spark, viewName, parquetDB, tableName)
		if err == nil {
			break
		}
		// For delete operations, if path doesn't exist that's acceptable (no data written)
		if opSymbol == "d" && strings.Contains(err.Error(), "PATH_NOT_FOUND") {
			t.Logf("Delete verification passed: Parquet path does not exist (no data written)")
			return
		}
		if attempt < maxRetries {
			t.Logf("Attempt %d/%d: Failed to create view, retrying in 2s: %v", attempt, maxRetries, err)
			time.Sleep(2 * time.Second)
		}
	}
	require.NoError(t, err, "Failed to create temporary view for Parquet files")

	selectQuery := fmt.Sprintf(
		"SELECT * FROM %s WHERE `_op_type` = '%s'",
		viewName, opSymbol,
	)
	// Kafka append keeps _op_type 'c'. Upsert writes c (first insert, Iceberg rewrite), u, or d.
	// col_included appears only on evolved/update rows.
	if driver == string(constants.Kafka) {
		if rowExpectation.Expected.HasColumn("col_included") {
			selectQuery += " AND `col_included` IS NOT NULL"
		}
	}
	t.Logf("Executing Parquet query: %s", selectQuery)

	df, err := spark.Sql(ctx, selectQuery)
	require.NoError(t, err, "Failed to run select query on Parquet files")

	rows, err := df.Collect(ctx)
	require.NoError(t, err, "Failed to collect rows from Parquet query")

	// For delete operations, accept both 0 and 1 row (both are valid outcomes)
	if opSymbol == "d" {
		if len(rows) > 0 {
			deletedID := rows[0].Value("_olake_id")
			require.NotEmpty(t, deletedID, "Delete verification failed: _olake_id should not be empty")
		}
		t.Logf("Delete verification passed: found %d row(s) for _op_type = 'd'", len(rows))
		return
	}

	// For non-delete operations, require at least one row
	require.NotEmpty(t, rows, "No rows returned for _op_type = '%s'", opSymbol)

	destRows := make([]map[string]interface{}, len(rows))
	for rowIdx, row := range rows {
		destRows[rowIdx] = make(map[string]interface{}, len(row.FieldNames()))
		for _, col := range row.FieldNames() {
			destRows[rowIdx][col] = row.Value(col)
		}
	}
	// every row the sync wrote for this op type is expected, once, and every expected row is there
	var expectedRows []map[string]any
	if normalized {
		expectedRows = rowExpectation.match(t, destRows, "Parquet")
	} else {
		expectedRows = rowExpectation.matchNonNormalizedRows(t, destRows, "Parquet")
	}
	for rowIdx, parquetMap := range destRows {
		for key, expected := range expectedRows[rowIdx] {
			val, ok := parquetMap[key]
			if !normalized && !ok {
				// not a column: the value is in the row's "data" JSON, in JSON's types, not the destination's
				continue
			}
			require.Truef(t, ok, "Row %d: missing column %q in Parquet result", rowIdx, key)
			if isNaN(expected) && isNaN(val) {
				continue
			}
			require.Equal(t, expected, sparkValueOf(expected, val),
				"Row %d: mismatch on %q: Parquet has %#v, expected %#v", rowIdx, key, val, expected)
		}
		if isCDC {
			for key := range defaultCDCColumnsSchema {
				val, ok := parquetMap[key]
				require.Truef(t, ok, "Row %d: missing column %q in Parquet result", rowIdx, key)
				// Kafka offset, partition can be 0, NotEmpty fails for 0 so we check for NotNil instead.
				if key == "_kafka_offset" || key == "_kafka_partition" {
					require.NotNil(t, val, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, val)
				} else {
					require.NotEmpty(t, val, "Row %d: expected column %q to be non-empty, got %#v", rowIdx, key, val)
				}
				if key == constants.CdcTimestamp {
					ts, ok := normalizeToTime(val)
					require.Truef(t, ok, "Row %d: expected %q to be a timestamp, got %T (%#v)", rowIdx, key, val, val)
					minAllowed := time.Now().Add(-1 * time.Hour)
					require.Falsef(t, ts.Before(time.Now().Add(-1*time.Hour)), "Row %d: %q is too old: %v, should not be earlier than %v", rowIdx, key, ts, minAllowed)
				}
			}
		}
		if !isCDC && parquetMap[constants.CdcTimestamp] != nil {
			ts, ok := normalizeToTime(parquetMap[constants.CdcTimestamp])
			require.Truef(t, ok, "expected %q to be a timestamp, got %T", constants.CdcTimestamp, parquetMap[constants.CdcTimestamp])
			// Normalize to UTC to keep tests stable across environments (Local vs UTC).
			require.Equal(t, time.Unix(0, 0).UTC(), ts.UTC())
		}
	}

	t.Logf("Verified Parquet synced data with respect to data synced from source[%s] found equal", driver)

	parquetSchema, _ := testutils.DescribeSchema(ctx, t, spark, viewName)
	for _, column := range excludedColumns {
		_, ok := parquetSchema[testutils.Reformat(column)]
		require.Falsef(t, ok, "Excluded column %q should not exist in Parquet schema", column)
	}

	require.NotEmpty(t, typeMapping, "the %s suite declares no type mapping; set Test.TypeMapping", driver)
	if !normalized {
		require.Empty(t, rawSchemaFailures(parquetSchema, datatypeSchema, nil),
			"%s/%s was synced with normalization off, so its columns are the olake columns and %q", parquetDB, tableName, rawDataColumn)
	}
	for col, dbType := range datatypeSchema {
		if !normalized {
			continue
		}
		pqType, found := parquetSchema[col]
		require.True(t, found, "Column %s not found in Parquet schema", col)

		expectedType, mapped := typeMapping[dbType]
		require.Truef(t, mapped, "column %s is declared as %q, which the %s suite's TypeMapping does not define; the declared types and the mapping must agree", col, dbType, driver)
		require.Equal(t, sparkTypeOf(expectedType), pqType,
			"Data type mismatch for column %s: expected %s, got %s", col, expectedType, pqType)
	}
	t.Logf("Verified datatypes in Parquet after sync")
	if normalized {
		verifyParquetBinaryTypes(ctx, t, parquetDB, tableName, datatypeSchema, typeMapping)
	}
	// Verify datatypes for CDC/default columns as well
	if isCDC {
		for col, expectedPqType := range defaultCDCColumnsSchema {
			pqType, found := parquetSchema[col]
			require.True(t, found, "CDC column %s not found in Parquet schema", col)
			require.Equal(t, expectedPqType, pqType,
				"CDC data type mismatch for column %s: expected %s, got %s", col, expectedPqType, pqType)
		}
	}
	t.Logf("Verified datatypes for CDC columns in Parquet after sync")
}

func normalizeToTime(v interface{}) (time.Time, bool) {
	switch ts := v.(type) {
	case time.Time:
		return ts, true
	case arrow.Timestamp:
		return time.Unix(0, int64(ts)*int64(time.Microsecond)).UTC(), true
	default:
		return time.Time{}, false
	}
}

// sparkTypeOf is the type Spark reports for an expected destination type. Iceberg's fixed[n] and
// parquet's FIXED_LEN_BYTE_ARRAY(n) both surface in Spark as plain binary, so a fixed width is
// asserted separately, from the destination's own metadata.
func sparkTypeOf(expected string) string {
	if _, fixed := fixedBinaryWidth(expected); fixed {
		return "binary"
	}
	return expected
}

// isNaN reports whether v is a NaN float; require.Equal never matches NaN with NaN.
func isNaN(v any) bool {
	switch f := v.(type) {
	case float64:
		return math.IsNaN(f)
	case float32:
		return math.IsNaN(float64(f))
	}
	return false
}

// sparkValueOf is a destination value in the form its expectation states it. A Decimal expectation is exact
// text at the column's scale; Spark returns a decimal as its unscaled integer.
func sparkValueOf(expected, actual any) any {
	if _, isDecimal := expected.(testutils.Decimal); !isDecimal {
		return actual
	}
	if v, isNum := actual.(decimal128.Num); isNum {
		_, fraction, _ := strings.Cut(string(expected.(testutils.Decimal)), ".")
		return testutils.Decimal(decimalText(v, len(fraction)))
	}
	return actual
}

// decimalText prints an unscaled integer at scale exactly, with every digit of the scale.
func decimalText(unscaled decimal128.Num, scale int) string {
	digits := unscaled.Abs().BigInt().String()
	if scale > 0 {
		digits = strings.Repeat("0", max(scale+1-len(digits), 0)) + digits
		digits = digits[:len(digits)-scale] + "." + digits[len(digits)-scale:]
	}
	if unscaled.Sign() < 0 {
		return "-" + digits
	}
	return digits
}

// fixedBinaryWidth parses the n of an expected fixed[n].
func fixedBinaryWidth(expected string) (int, bool) {
	inner, ok := strings.CutPrefix(expected, "fixed[")
	if !ok || !strings.HasSuffix(inner, "]") {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSuffix(inner, "]"))
	return n, err == nil && n > 0
}

// binaryExpectations picks the columns expected to land as bytes, with the precise type each
// should have: fixed[n] or binary.
func binaryExpectations(datatypeSchema, typeMapping map[string]string) map[string]string {
	precise := map[string]string{}
	for col, dbType := range datatypeSchema {
		expected := typeMapping[dbType]
		if _, fixed := fixedBinaryWidth(expected); fixed || expected == "binary" {
			precise[col] = expected
		}
	}
	return precise
}

// parquetKindOf is the parquet physical type an expected byte type must be written as.
func parquetKindOf(expected string) string {
	if n, fixed := fixedBinaryWidth(expected); fixed {
		return fmt.Sprintf("FIXED_LEN_BYTE_ARRAY(%d)", n)
	}
	return "BYTE_ARRAY"
}

// verifyIcebergBinaryTypes asserts the byte columns' types from the table's own metadata, where
// fixed[16] and binary are distinct; in Spark's view of the table they are not.
func verifyIcebergBinaryTypes(ctx context.Context, t *testing.T, spark sql.SparkSession, fullTableName string, datatypeSchema, typeMapping map[string]string) {
	t.Helper()
	expected := binaryExpectations(datatypeSchema, typeMapping)
	if len(expected) == 0 {
		return
	}
	schema, err := testutils.IcebergSchemaTypes(ctx, spark, fullTableName)
	require.NoError(t, err, "failed to read the Iceberg schema of %s", fullTableName)
	actual := make(map[string]string, len(expected))
	for col := range expected {
		actual[col] = schema[col]
	}
	require.Equal(t, expected, actual, "binary columns of %s land with a different Iceberg type than expected (Spark shows fixed[n] as binary, so this reads the table metadata)", fullTableName)
	t.Logf("Verified fixed and variable-length binary types in the Iceberg schema of %s", fullTableName)
}

// verifyParquetBinaryTypes asserts the byte columns' physical types from every parquet file's
// footer, where FIXED_LEN_BYTE_ARRAY(16) and BYTE_ARRAY are distinct; in Spark's view of the
// files they are not.
func verifyParquetBinaryTypes(ctx context.Context, t *testing.T, parquetDB, tableName string, datatypeSchema, typeMapping map[string]string) {
	t.Helper()
	precise := binaryExpectations(datatypeSchema, typeMapping)
	if len(precise) == 0 {
		return
	}
	expected := make(map[string]string, len(precise))
	for col, typ := range precise {
		expected[col] = parquetKindOf(typ)
	}
	client, err := testutils.NewMinIOClient()
	require.NoError(t, err)
	files, err := testutils.ParquetColumnKinds(ctx, client, parquetDB, tableName)
	require.NoError(t, err, "failed to read the parquet footers of %s/%s", parquetDB, tableName)
	require.NotEmpty(t, files, "no parquet files found for %s/%s", parquetDB, tableName)
	for file, columns := range files {
		actual := make(map[string]string, len(expected))
		for col := range expected {
			actual[col] = columns[col]
		}
		require.Equal(t, expected, actual, "binary columns in %s carry a different parquet physical type than expected (Spark shows both as binary, so this reads the footer)", file)
	}
	t.Logf("Verified fixed and variable-length binary types in %d parquet footer(s) of %s/%s", len(files), parquetDB, tableName)
}
