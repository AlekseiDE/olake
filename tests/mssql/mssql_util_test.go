package mssql

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/jmoiron/sqlx"
	_ "github.com/microsoft/go-mssqldb"
)

// cdcMetadataMu serializes CDC enable/disable: both write the server-wide msdb.dbo.cdc_jobs, so two
// suites doing it at once deadlock there (error 1205).
var cdcMetadataMu sync.Mutex

// execCDCMetadata runs a CDC metadata statement, retrying while SQL Server reports it as the
// deadlock victim (error 1205, which asks the caller to rerun). Returns the last error otherwise.
func execCDCMetadata(ctx context.Context, t *testing.T, db *sqlx.DB, query string) error {
	t.Helper()
	cdcMetadataMu.Lock()
	defer cdcMetadataMu.Unlock()

	var err error
	for attempt := 1; attempt <= 5; attempt++ {
		if _, err = db.ExecContext(ctx, query); err == nil {
			return nil
		}
		if !strings.Contains(err.Error(), "was deadlocked on lock resources") {
			return err
		}
		t.Logf("CDC metadata statement lost a deadlock (attempt %d/5), retrying: %s", attempt, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * time.Second):
		}
	}
	return err
}

// ExecuteQuery runs operation on the source. A source-wide operation (the cases below) runs
// once; any other operation is a table operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQuery.
func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	config := conf.SourceBaseConfig
	dbName := config.String("database")
	ensureSuiteDatabase(ctx, t, config, dbName)
	connStr := fmt.Sprintf("sqlserver://%s:%s@%s:%d?database=%s&encrypt=disable",
		config.String("username"),
		config.String("password"),
		config.Host("host"),
		config.Int("port"),
		dbName,
	)
	db, err := sqlx.ConnectContext(ctx, "sqlserver", connStr)
	require.NoError(t, err, "failed to connect to mssql")
	defer func() {
		require.NoError(t, db.Close())
	}()

	switch operation {
	case "drop-all":
		require.NoError(t, execCDCMetadata(ctx, t, db, `
			DECLARE @schema SYSNAME, @table SYSNAME, @capture SYSNAME, @drop NVARCHAR(MAX);
			DECLARE tables CURSOR LOCAL FAST_FORWARD FOR
				SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
				WHERE TABLE_TYPE = 'BASE TABLE'
				AND TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA', 'sys', 'cdc')
				AND NOT (TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'systranschemas');
			OPEN tables;
			FETCH NEXT FROM tables INTO @schema, @table;
			WHILE @@FETCH_STATUS = 0
			BEGIN
				SET @capture = NULL;
				IF OBJECT_ID('cdc.change_tables') IS NOT NULL
					SELECT @capture = capture_instance FROM cdc.change_tables
					WHERE source_object_id = OBJECT_ID(QUOTENAME(@schema) + '.' + QUOTENAME(@table));
				IF @capture IS NOT NULL
					EXEC sys.sp_cdc_disable_table
						@source_schema = @schema, @source_name = @table, @capture_instance = @capture;
				SET @drop = N'DROP TABLE ' + QUOTENAME(@schema) + N'.' + QUOTENAME(@table);
				EXEC sys.sp_executesql @drop;
				FETCH NEXT FROM tables INTO @schema, @table;
			END
			CLOSE tables;
			DEALLOCATE tables;`), "failed to drop all tables")

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQuery(ctx, t, conf, tableKey, operation)
		}
		return
	}
}

// ExecuteTableQuery runs a table operation on the one table keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	// The suite picks the database, not just the table: separate tables still race on DDL like
	// DROP/CREATE TABLE, which modify database-scoped shared metadata (system catalog, cdc schema)
	// and fail the loser as the deadlock victim. The name is read from the rendered source.json, so
	// olake and these queries agree by construction, and ensureSuiteDatabase provisions it with CDC.
	config := conf.SourceBaseConfig
	dbName := config.String("database")
	ensureSuiteDatabase(ctx, t, config, dbName)
	connStr := fmt.Sprintf("sqlserver://%s:%s@%s:%d?database=%s&encrypt=disable",
		config.String("username"),
		config.String("password"),
		config.Host("host"),
		config.Int("port"),
		dbName,
	)

	db, err := sqlx.ConnectContext(ctx, "sqlserver", connStr)
	require.NoError(t, err, "failed to connect to mssql")
	defer func() {
		require.NoError(t, db.Close())
	}()

	// integration test uses only one stream for testing
	integrationTestTable := conf.TableName(tableKey)

	// A capture instance is SQL Server’s logical CDC stream for a table.
	captureInstance := fmt.Sprintf("dbo_%s", integrationTestTable)

	switch operation {
	case "create":
		// Create the table in dbo schema
		createTable := fmt.Sprintf(`
			IF OBJECT_ID('dbo.%s', 'U') IS NULL
			BEGIN
				CREATE TABLE dbo.%s (
					id INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
					id_cursor INT NOT NULL,
					col_cursor_decimal DECIMAL(20,4) NULL,

					col_tinyint TINYINT NOT NULL,
					col_smallint SMALLINT NOT NULL,
					col_int INT NOT NULL,
					col_bigint BIGINT NOT NULL,
					col_decimal DECIMAL(18,2) NOT NULL,
					col_numeric NUMERIC(10,5) NOT NULL,
					col_smallmoney SMALLMONEY NOT NULL,
					col_money MONEY NOT NULL,
					col_float FLOAT NOT NULL,
					col_real REAL NOT NULL,
					col_bit BIT NOT NULL,

					col_char CHAR(10) NOT NULL,
					col_varchar VARCHAR(255) NOT NULL,
					col_text TEXT NOT NULL,
					col_nchar NCHAR(10) NOT NULL,
					col_nvarchar NVARCHAR(255) NOT NULL,
					col_ntext NTEXT NOT NULL,

					col_date DATE NOT NULL,
					col_time TIME NOT NULL,
					col_smalldatetime SMALLDATETIME NOT NULL,
					col_datetime DATETIME NOT NULL,
					col_datetime2 DATETIME2(6) NOT NULL,
					col_datetimeoffset DATETIMEOFFSET(6) NOT NULL,
					col_uniqueidentifier UNIQUEIDENTIFIER NOT NULL,

					col_xml XML NOT NULL,
					col_sysname SYSNAME NOT NULL,

					col_image IMAGE NOT NULL,
					col_hierarchyid HIERARCHYID NOT NULL,
					col_sql_variant SQL_VARIANT NOT NULL,

					col_int_nullable INT NULL,
					col_varchar_nullable VARCHAR(255) NULL,
					col_datetime2_nullable DATETIME2(6) NULL,
					col_tinyint_edge TINYINT NULL,
					col_smallint_edge SMALLINT NULL,
					col_int_edge INT NULL,
					col_bigint_edge BIGINT NULL,
					col_decimal_38_0 DECIMAL(38,0) NULL,
					col_decimal_38_38 DECIMAL(38,38) NULL,
					col_money_edge MONEY NULL,
					col_smallmoney_edge SMALLMONEY NULL,
					col_float_max FLOAT NULL,
					col_float_tiny FLOAT NULL,
					col_real_max REAL NULL,
					col_date_edge DATE NULL,
					col_datetime_edge DATETIME NULL,
					col_datetime2_edge DATETIME2(6) NULL,
					col_dto_edge DATETIMEOFFSET(6) NULL,
					col_smalldt_edge SMALLDATETIME NULL,
					col_time_edge TIME NULL,
					col_nvarchar_special NVARCHAR(255) NULL,
					col_varchar_empty VARCHAR(255) NULL,
					col_nvarchar_max NVARCHAR(MAX) NULL,
					col_bit_nullable BIT NULL,
					col_null_to_val INT NULL,
					col_val_to_null INT NULL,
					col_null_stay INT NULL,
					col_null_bigint BIGINT NULL,
					col_null_decimal DECIMAL(38,10) NULL,
					col_null_float FLOAT NULL,
					col_null_nvarchar NVARCHAR(255) NULL,
					col_null_date DATE NULL,
					col_null_datetime2 DATETIME2(6) NULL,
					col_null_uniqueid UNIQUEIDENTIFIER NULL,
					col_val_to_null_nvarchar NVARCHAR(255) NULL,
					col_val_to_null_datetime2 DATETIME2(6) NULL,
					col_val_to_null_decimal DECIMAL(18,2) NULL,

					col_binary BINARY(4) NULL,
					col_varbinary VARBINARY(8) NULL,

					created_at DATETIME2(6) NOT NULL,
					excludedColumn INT NULL,
				);
			END;
		`, integrationTestTable, integrationTestTable)
		_, err = db.ExecContext(ctx, createTable)
		require.NoError(t, err, "failed to create integration test table")

		// Always drop existing capture instance first to ensure fresh start_lsn
		// This handles cases where the capture instance wasn't properly cleaned up
		dropExistingCDC := fmt.Sprintf(`
			IF EXISTS (
				SELECT 1
				FROM cdc.change_tables
				WHERE capture_instance = N'%s'
			)
			BEGIN
				EXEC sys.sp_cdc_disable_table
					@source_schema = N'dbo',
					@source_name   = N'%s',
					@capture_instance = N'%s';
			END;
		`, captureInstance, integrationTestTable, captureInstance)
		_ = execCDCMetadata(ctx, t, db, dropExistingCDC)

		// Enable CDC for table - always create fresh capture instance
		enableTableCDC := fmt.Sprintf(`
			EXEC sys.sp_cdc_enable_table
				@source_schema = N'dbo',
				@source_name   = N'%s',
				@capture_instance = N'%s',
				@role_name     = NULL
		`, integrationTestTable, captureInstance)
		require.NoError(t, execCDCMetadata(ctx, t, db, enableTableCDC), "failed to enable CDC on integration test table")

		ensureFastCDCPolling(ctx, t, db)
		startCDCCapture(ctx, t, db)

		// Wait until current_max_lsn >= start_lsn of the capture instance so CDC is ready for sync
		verifyCDCEnabled(ctx, t, db, captureInstance)

	case "drop":
		// Disable CDC before dropping table to ensure capture instance is cleaned up
		// This prevents "capture instance already exists" errors in subsequent test runs
		disableTableCDC := fmt.Sprintf(`
			IF EXISTS (
				SELECT 1
				FROM cdc.change_tables
				WHERE capture_instance = N'%s'
			)
			BEGIN
				EXEC sys.sp_cdc_disable_table
					@source_schema = N'dbo',
					@source_name   = N'%s',
					@capture_instance = N'%s';
			END;
		`, captureInstance, integrationTestTable, captureInstance)
		if err = execCDCMetadata(ctx, t, db, disableTableCDC); err != nil {
			t.Logf("failed to disable CDC on integration test table: %s", err)
		}

		_, err = db.ExecContext(ctx, fmt.Sprintf(`IF OBJECT_ID('dbo.%s','U') IS NOT NULL DROP TABLE dbo.%s;`, integrationTestTable, integrationTestTable))
		require.NoError(t, err, "failed to drop integration test table")

	case "clean":
		_, err := db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM dbo.%s;`, integrationTestTable))
		require.NoError(t, err, "failed to clean integration test table")

	case "add":
		insertTestData(ctx, t, db, integrationTestTable, "varchar_val")

	case "insert":
		insertCDCRows(ctx, t, db, integrationTestTable, "varchar_val")

	case "insert_2pc":
		overrides := map[string]string{"id_cursor": "7", "col_cursor_decimal": "7", "excludedColumn": "NULL"}
		row := mssqlRow(overrides)
		query := mssqlInsertQuery(integrationTestTable, row)
		_, err2 := db.ExecContext(ctx, query)
		require.NoError(t, err2, "failed to insert CDC row (insert_2pc)")

	// The partition suite's operations (see integration.PartitionAddOp): the standard rows and one seeded row per
	// partition column, the move of every seeded row to another partition, and the delete of the first seeded row.
	case integration.PartitionAddOp:
		insertTestData(ctx, t, db, integrationTestTable, "varchar_val")
		insertPartitionRows(ctx, t, db, conf, tableKey)

	case integration.PartitionUpdateOp, integration.PartitionCDCUpdateOp:
		movePartitionRows(ctx, t, db, conf, tableKey)

	case integration.PartitionDeleteOp:
		query := fmt.Sprintf("DELETE FROM dbo.%s WHERE %s = %d", integrationTestTable, mssqlRowKey, integration.PartitionSeedID)
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, "failed to delete the first seeded row")

	case "post_recovery":
		// the 2PC suite's sync after recovery reads what is already in the source
		return

	case "update", "cdc_update":
		updateCDCRow(ctx, t, db, integrationTestTable)

	case "delete":
		_, err := db.ExecContext(ctx, fmt.Sprintf(`DELETE FROM dbo.%s WHERE id = 6;`, integrationTestTable))
		require.NoError(t, err, "failed to delete CDC row")

	case "evolve-schema":
		// Schema evolution: widen col_int from int -> bigint
		stmt := fmt.Sprintf(`ALTER TABLE dbo.%s ALTER COLUMN col_int BIGINT NOT NULL;`, integrationTestTable)
		_, err := db.ExecContext(ctx, stmt)
		require.NoError(t, err, "failed to evolve schema")

	default:
		t.Fatalf("Unsupported operation: %s", operation)
	}

	switch operation {
	case "add", "insert", "insert_2pc", "update", "cdc_update", "delete",
		integration.PartitionAddOp, integration.PartitionUpdateOp, integration.PartitionCDCUpdateOp, integration.PartitionDeleteOp:
		waitForCDCCapture(ctx, t, db)
	}
}

// suiteDatabasesEnsured tracks the databases this process has provisioned, so ensureSuiteDatabase
// touches master once per suite, not once per operation.
var (
	suiteDatabasesEnsured   = map[string]bool{}
	suiteDatabasesEnsuredMu sync.Mutex
)

// ensureSuiteDatabase creates the suite's CDC-enabled database when the volume lacks it.
func ensureSuiteDatabase(ctx context.Context, t *testing.T, config testutils.SourceConfig, dbName string) {
	t.Helper()
	suiteDatabasesEnsuredMu.Lock()
	defer suiteDatabasesEnsuredMu.Unlock()
	if suiteDatabasesEnsured[dbName] {
		return
	}

	master, err := sqlx.ConnectContext(ctx, "sqlserver",
		fmt.Sprintf("sqlserver://%s:%s@%s:%d?database=master&encrypt=disable",
			config.String("username"), config.String("password"), config.Host("host"), config.Int("port")))
	require.NoError(t, err, "failed to connect to master to provision %s", dbName)
	defer func() { require.NoError(t, master.Close()) }()

	_, err = master.ExecContext(ctx, fmt.Sprintf(`IF DB_ID(N'%s') IS NULL CREATE DATABASE [%s];`, dbName, dbName))
	require.NoError(t, err, "failed to create database %s", dbName)
	// sp_cdc_enable_db acts on the current database; USE binds it within this one batch. Through
	// execCDCMetadata for the msdb mutex: enabling CDC writes the same shared job metadata.
	require.NoError(t, execCDCMetadata(ctx, t, master, fmt.Sprintf(
		`USE [%s]; IF EXISTS (SELECT 1 FROM sys.databases WHERE name = N'%s' AND is_cdc_enabled = 0) EXEC sys.sp_cdc_enable_db;`,
		dbName, dbName)), "failed to enable CDC on database %s", dbName)
	suiteDatabasesEnsured[dbName] = true
}

// cdcCaptureJobStatus reports this database's capture job: 1 running, 0 stopped, -1 not registered.
// Pinned to the agent's current session, so rows a previous one left behind do not read as running.
func cdcCaptureJobStatus(ctx context.Context, db *sqlx.DB) (int, error) {
	var status int
	err := db.QueryRowContext(ctx, `
		DECLARE @job_id UNIQUEIDENTIFIER = (
			SELECT job_id FROM msdb.dbo.sysjobs WHERE name = N'cdc.' + DB_NAME() + N'_capture');
		SELECT CASE
			WHEN @job_id IS NULL THEN -1
			WHEN EXISTS (
				SELECT 1 FROM msdb.dbo.sysjobactivity
				WHERE job_id = @job_id
					AND session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
					AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL) THEN 1
			ELSE 0 END;`).Scan(&status)
	return status, err
}

// startCDCCapture starts the database's capture job and waits for the agent to report it running.
// drop-all's sp_cdc_disable_table stops the job as it removes the last capture instance, and
// re-enabling the table does not start it again -- so without this the LSN verifyCDCEnabled waits
// for never moves.
func startCDCCapture(ctx context.Context, t *testing.T, db *sqlx.DB) {
	t.Helper()
	const (
		pollInterval = 500 * time.Millisecond
		timeout      = 30 * time.Second
	)

	deadline := time.Now().Add(timeout)
	for {
		switch status, err := cdcCaptureJobStatus(ctx, db); {
		case err != nil:
			t.Logf("startCDCCapture: read capture job status: %s", err)
		case status != 0:
			return // running, or no job to start
		}
		// The agent's "already running" refusal is authoritative even when sysjobactivity lags it;
		// "already has a pending request" is not, so the poll above settles that one.
		if err := execCDCMetadata(ctx, t, db, `
			DECLARE @job SYSNAME = N'cdc.' + DB_NAME() + N'_capture';
			IF EXISTS (SELECT 1 FROM msdb.dbo.sysjobs WHERE name = @job)
				EXEC msdb.dbo.sp_start_job @job_name = @job;`); err != nil {
			if strings.Contains(err.Error(), "is already running") {
				return
			}
			t.Logf("startCDCCapture: start request refused: %s", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("CDC capture job did not start within %v", timeout)
		}
		time.Sleep(pollInterval)
	}
}

// ensureFastCDCPolling drops this database's CDC capture job to the minimum 1s polling interval
// (default 5s) -- the cycle every create / wait-cdc-catchup, and the driver's own catch-up, waits out.
func ensureFastCDCPolling(ctx context.Context, t *testing.T, db *sqlx.DB) {
	t.Helper()

	var interval int
	err := db.QueryRowContext(ctx,
		`SELECT pollinginterval FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture'`).Scan(&interval)
	if err != nil || interval == 1 {
		return // no capture job registered yet, or already fast
	}
	if err := execCDCMetadata(ctx, t, db,
		`EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1;`); err != nil {
		t.Logf("could not lower the CDC capture polling interval (staying on the 5s default): %s", err)
	}
}

// verifyCDCEnabled polls until sys.fn_cdc_get_max_lsn() >= start_lsn of the
// given capture instance, so the capture instance is ready for CDC sync.
func verifyCDCEnabled(ctx context.Context, t *testing.T, db *sqlx.DB, captureInstance string) {
	t.Helper()
	const (
		pollInterval = 500 * time.Millisecond
		timeout      = 30 * time.Second
	)

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var startLSN []byte
		qStart := fmt.Sprintf(`
			SELECT start_lsn FROM cdc.change_tables WHERE capture_instance = N'%s'
		`, captureInstance)
		if err := db.QueryRowContext(ctx, qStart).Scan(&startLSN); err != nil {
			t.Logf("verifyCDCEnabled: get start_lsn: %v", err)
			time.Sleep(pollInterval)
			continue
		}
		var currentMaxLSN []byte
		if err := db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&currentMaxLSN); err != nil {
			t.Logf("verifyCDCEnabled: get max_lsn: %v", err)
			time.Sleep(pollInterval)
			continue
		}
		if bytes.Compare(currentMaxLSN, startLSN) >= 0 {
			return
		}
		time.Sleep(pollInterval)
	}

	t.Fatalf("CDC capture instance %s not ready within %v (current_max_lsn never reached start_lsn)", captureInstance, timeout)
}

// waitForCDCCapture blocks until the capture job's processed high-water mark
// (sys.fn_cdc_get_max_lsn()) advances past its current value, i.e. until the job has completed a
// transaction-log scan that includes the DML the caller just committed (this test database has no
// other writers). A CDC sync only reads changes up to that mark, so syncing earlier would see no
// rows. Timing out is not an error: if the capture job processed the DML before the baseline was
// read, the mark only moves on future activity — proceeding then costs no more than the blind
// 20-second sleep this wait replaced.
func waitForCDCCapture(ctx context.Context, t *testing.T, db *sqlx.DB) {
	t.Helper()
	const (
		pollInterval = 500 * time.Millisecond
		timeout      = 20 * time.Second
	)

	var baseline []byte
	err := db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&baseline)
	require.NoError(t, err, "failed to read CDC max LSN baseline")

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var current []byte
		if err := db.QueryRowContext(ctx, "SELECT sys.fn_cdc_get_max_lsn()").Scan(&current); err != nil {
			t.Logf("waitForCDCCapture: get max_lsn: %v", err)
		} else if bytes.Compare(current, baseline) > 0 {
			return
		}
		time.Sleep(pollInterval)
	}
	t.Logf("waitForCDCCapture: max LSN did not advance within %v (capture job may have already scanned the change); proceeding", timeout)
}

// insertCDCRows inserts the row the CDC insert case syncs, with varcharVal in col_varchar, and a row the filter drops.
func insertCDCRows(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, varcharVal string) {
	t.Helper()
	overrides := map[string]string{
		"id_cursor": "6", "col_cursor_decimal": "6", "col_varchar": "'" + varcharVal + "'", "excludedColumn": "101",
	}
	row := mssqlRow(overrides)
	query := mssqlInsertQuery(tableName, row)
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "failed to insert CDC row")

	// the filtered row with a col_cursor_decimal that tops every other row's, and the CDC row's cursor and excluded
	// column
	filteredOverrides := maps.Clone(mssqlFilteredOverrides)
	filteredOverrides["id_cursor"] = mssqlOverride{sql: "6"}
	filteredOverrides["col_cursor_decimal"] = mssqlOverride{sql: "9999999999999999.9999"}
	filteredOverrides["excludedColumn"] = mssqlOverride{sql: "101"}
	filteredRow, _ := mssqlOverriddenRow(filteredOverrides)
	filteredQuery := mssqlInsertQuery(tableName, filteredRow)
	_, err = db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "failed to insert filtered CDC row")
}

// updateCDCRow runs the update step on row 1 of tableName: every column of mssqlUpdateOverrides set to its literal.
func updateCDCRow(ctx context.Context, t *testing.T, db *sqlx.DB, tableName string) {
	t.Helper()
	query := mssqlUpdateQuery(tableName, mssqlUpdateOverrides)
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "failed to update CDC row")
}

// mssqlUpdateQuery is the UPDATE of row 1 of dbo.tableName that sets every column of overrides to its literal, in
// mssqlSeedColumns order.
func mssqlUpdateQuery(tableName string, overrides map[string]mssqlOverride) string {
	assignments := make([]string, 0, len(overrides))
	for _, column := range mssqlSeedColumns {
		override, ok := overrides[column.name]
		if !ok {
			continue
		}
		assignments = append(assignments, column.name+" = "+override.sql)
	}
	return fmt.Sprintf("UPDATE dbo.%s SET %s WHERE id = 1;", tableName, strings.Join(assignments, ", "))
}

// insertTestData inserts the standard rows 1 to 5 and a row the filter drops.
func insertTestData(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, varcharVal string) {
	t.Helper()
	for i := 1; i <= 5; i++ {
		// the standard row i: row 1 with its cursors and varcharVal
		overrides := map[string]string{
			"id_cursor":          strconv.Itoa(i),
			"col_cursor_decimal": strconv.Itoa(i),
			"col_varchar":        "'" + varcharVal + "'",
		}
		row := mssqlRow(overrides)
		query := mssqlInsertQuery(tableName, row)
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
	// insert a filtered row: every suite's base filter drops its col_decimal, the decimal filter suites keep it
	filteredRow, _ := mssqlOverriddenRow(mssqlFilteredOverrides)
	filteredQuery := mssqlInsertQuery(tableName, filteredRow)
	_, err := db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// insertPartitionRows inserts the seeded rows of the table keyed by tableKey (mssqlPartitionOverrides in
// mssql_partition_test.go): row 1 under the seeded id, with the row's overrides on top. The key column is an IDENTITY,
// so each insert switches IDENTITY_INSERT on for itself, and the identity is set back to the last standard row
// afterwards: an explicit key above the current identity moves it, and the standard insert must still write rows 7
// and 8.
func insertPartitionRows(ctx context.Context, t *testing.T, db *sqlx.DB, conf *testutils.TestConfig, tableKey string) {
	t.Helper()
	tableName := conf.TableName(tableKey)
	rows := mssqlPartitionOverrides(t, conf.Tables[tableKey].StreamSettings)
	for i, overrides := range rows {
		source, _ := mssqlOverriddenRow(overrides)
		source[mssqlRowKey] = fmt.Sprint(integration.PartitionSeedID + i)
		insert := mssqlInsertQuery(tableName, source)
		query := fmt.Sprintf("SET IDENTITY_INSERT dbo.%[1]s ON; %[2]s; SET IDENTITY_INSERT dbo.%[1]s OFF;", tableName, insert)
		_, err := db.ExecContext(ctx, query)
		require.NoErrorf(t, err, "failed to seed partition row %d into %s", i, tableName)
	}
	var lastStandardKey int
	lastKeyQuery := fmt.Sprintf("SELECT MAX(%s) FROM dbo.%s WHERE %s < %d", mssqlRowKey, tableName, mssqlRowKey, integration.PartitionSeedID)
	require.NoErrorf(t, db.GetContext(ctx, &lastStandardKey, lastKeyQuery), "failed to read the last standard key of %s", tableName)
	reseedQuery := fmt.Sprintf("DBCC CHECKIDENT ('dbo.%s', RESEED, %d)", tableName, lastStandardKey)
	_, err := db.ExecContext(ctx, reseedQuery)
	require.NoErrorf(t, err, "failed to reset the identity of %s", tableName)
	t.Logf("Seeded %d partition rows into %s", len(rows), tableName)
}

// movePartitionRows moves every seeded row of the table keyed by tableKey to the next seeded row's partitions
// (mssqlPartitionMoveTarget): every partition column takes the target row's value, which is row 1's when the target
// row does not override it. The moved row gets a cursor above every earlier one, so the incremental sync reads it.
func movePartitionRows(ctx context.Context, t *testing.T, db *sqlx.DB, conf *testutils.TestConfig, tableKey string) {
	t.Helper()
	tableName := conf.TableName(tableKey)
	settings := conf.Tables[tableKey].StreamSettings
	rows := mssqlPartitionOverrides(t, settings)
	columns := integration.PartitionSeedColumns(settings)
	for i := range rows {
		targetOverrides := mssqlPartitionMoveTarget(rows, i)
		target, _ := mssqlOverriddenRow(targetOverrides)
		assignments := []string{fmt.Sprintf("id_cursor = %d", integration.PartitionMovedCursor+i)}
		for _, column := range columns {
			assignments = append(assignments, column+" = "+target[column])
		}
		query := fmt.Sprintf("UPDATE dbo.%s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), mssqlRowKey, integration.PartitionSeedID+i)
		_, err := db.ExecContext(ctx, query)
		require.NoErrorf(t, err, "failed to move partition row %d of %s", i, tableName)
	}
	t.Logf("Moved %d partition rows of %s to the next row's partitions", len(rows), tableName)
}

// mssqlSeedColumn is one column of the rows the MSSQL suites insert, with its SQL literal in standard row 1. A row that
// differs from row 1 overrides only the columns it changes (mssqlRow), the row the filter drops included
// (mssqlFilteredOverrides). An empty value leaves the column out of the INSERT: the identity key.
type mssqlSeedColumn struct {
	name  string
	value string
}

// mssqlSeedColumns is the one place the source values of standard row 1 live, in INSERT column order. Its expected
// values are ExpectedMSSQLData.
var mssqlSeedColumns = []mssqlSeedColumn{
	{name: "id", value: ""},
	{name: "id_cursor", value: "1"},
	{name: "col_cursor_decimal", value: "1"},
	{name: "col_tinyint", value: "3"},
	{name: "col_smallint", value: "5"},
	{name: "col_int", value: "10"},
	{name: "col_bigint", value: "19"},
	{name: "col_decimal", value: "123.50"},
	{name: "col_numeric", value: "10.12500"},
	{name: "col_smallmoney", value: "1.2500"},
	{name: "col_money", value: "2.5000"},
	{name: "col_float", value: "123.50"},
	{name: "col_real", value: "12.50"},
	{name: "col_bit", value: "1"},
	{name: "col_char", value: "'char_val__'"},
	{name: "col_varchar", value: "'varchar_val'"},
	{name: "col_text", value: "'text_val'"},
	{name: "col_nchar", value: "N'nchar_val_'"},
	{name: "col_nvarchar", value: "N'nvarchar_val'"},
	{name: "col_ntext", value: "N'ntext_val'"},
	{name: "col_date", value: "'2023-01-01'"},
	{name: "col_time", value: "'12:00:00'"},
	{name: "col_smalldatetime", value: "'2023-01-01 12:00:00'"},
	{name: "col_datetime", value: "'2023-01-01 12:00:00'"},
	{name: "col_datetime2", value: "'2023-01-01 12:00:00.573605'"},
	{name: "col_datetimeoffset", value: "'2023-01-01 12:00:00.573605 +00:00'"},
	{name: "col_uniqueidentifier", value: "'123e4567-e89b-12d3-a456-426614174000'"},
	{name: "col_xml", value: "'<xml>test</xml>'"},
	{name: "col_sysname", value: "'sysname_val'"},
	{name: "col_image", value: "0x43434343"},
	{name: "col_hierarchyid", value: "hierarchyid::Parse('/1/1/')"},
	{name: "col_sql_variant", value: "CAST('variant_base' AS sql_variant)"},
	{name: "col_int_nullable", value: "NULL"},
	{name: "col_varchar_nullable", value: "NULL"},
	{name: "col_datetime2_nullable", value: "NULL"},
	{name: "col_tinyint_edge", value: "0"},
	{name: "col_smallint_edge", value: "-32768"},
	{name: "col_int_edge", value: "-2147483648"},
	{name: "col_bigint_edge", value: "-9223372036854775808"},
	{name: "col_decimal_38_0", value: "99999999999999999999999999999999999999"},
	{name: "col_decimal_38_38", value: "0.99999999999999999999999999999999999999"},
	{name: "col_money_edge", value: "-922337203685477.5808"},
	{name: "col_smallmoney_edge", value: "-214748.3648"},
	{name: "col_float_max", value: "1.7976931348623157E+308"},
	{name: "col_float_tiny", value: "2.2250738585072014E-308"},
	{name: "col_real_max", value: "3.4028234E+38"},
	{name: "col_date_edge", value: "'0001-01-01'"},
	{name: "col_datetime_edge", value: "'1753-01-01 00:00:00'"},
	{name: "col_datetime2_edge", value: "'0001-01-01 00:00:00'"},
	{name: "col_dto_edge", value: "'2024-06-15 10:30:00 +14:00'"},
	{name: "col_smalldt_edge", value: "'1900-01-01 00:00:00'"},
	{name: "col_time_edge", value: "'00:00:00'"},
	{name: "col_nvarchar_special", value: `N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉'`},
	{name: "col_varchar_empty", value: "''"},
	{name: "col_nvarchar_max", value: "REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000)"},
	{name: "col_bit_nullable", value: "NULL"},
	{name: "col_null_to_val", value: "NULL"},
	{name: "col_val_to_null", value: "5"},
	{name: "col_null_stay", value: "NULL"},
	{name: "col_null_bigint", value: "NULL"},
	{name: "col_null_decimal", value: "NULL"},
	{name: "col_null_float", value: "NULL"},
	{name: "col_null_nvarchar", value: "NULL"},
	{name: "col_null_date", value: "NULL"},
	{name: "col_null_datetime2", value: "NULL"},
	{name: "col_null_uniqueid", value: "NULL"},
	{name: "col_val_to_null_nvarchar", value: "N'x'"},
	{name: "col_val_to_null_datetime2", value: "'2023-01-01 00:00:00'"},
	{name: "col_val_to_null_decimal", value: "2.50"},
	{name: "col_binary", value: "0x41424344"},
	{name: "col_varbinary", value: "0x4142434445"},
	{name: "created_at", value: "'2023-01-01 12:00:00.573605'"},
	{name: "excludedColumn", value: "100"},
}

// mssqlRow is row 1's SQL literal of every column, by column name, with overrides on top.
func mssqlRow(overrides map[string]string) map[string]string {
	row := make(map[string]string, len(mssqlSeedColumns))
	for _, column := range mssqlSeedColumns {
		row[column.name] = column.value
	}
	maps.Copy(row, overrides)
	return row
}

// mssqlOverride is one column of a row that differs from row 1, on both sides: the SQL literal the source is given and
// the value the destination returns for it. A nil expected value leaves the column unchecked; mssqlNull checks that the
// destination holds NULL.
type mssqlOverride struct {
	sql      string
	expected any
}

// mssqlNullValue is the type of mssqlNull.
type mssqlNullValue struct{}

// mssqlNull is the expected value of an override whose column the destination must hold as NULL.
var mssqlNull = mssqlNullValue{}

// mssqlOverriddenRow is row 1 with overrides on top, on both sides: the source row (mssqlRow) and the expected row
// (ExpectedMSSQLData). Row 1 is the one base; a row that differs from it names only the columns it changes.
// overrides is only read.
func mssqlOverriddenRow(overrides map[string]mssqlOverride) (source map[string]string, expected map[string]any) {
	source = mssqlRow(nil)
	expected = maps.Clone(ExpectedMSSQLData)
	for column, override := range overrides {
		source[column] = override.sql
		_, isNull := override.expected.(mssqlNullValue)
		switch {
		case override.expected == nil:
			delete(expected, column)
		case isNull:
			expected[column] = nil
		default:
			expected[column] = override.expected
		}
	}
	return source, expected
}

// mssqlFilteredOverrides are the columns the row the filter drops overrides on row 1: its cursors, the col_decimal every
// suite's base filter drops, its excluded column, and the columns the filter suite's tables filter on
// (mssql_filter_test.go), each set below row 1's value or to another one so every filter table drops the row: integer
// 0, bigint 0, real 0, bit false, varchar 'filtered_val' and a 2021 datetime2. Every other column keeps row 1's value.
var mssqlFilteredOverrides = map[string]mssqlOverride{
	"id_cursor":          {sql: "-1"},
	"col_cursor_decimal": {sql: "-1"},
	"col_int":            {sql: "0", expected: int32(0)},
	"col_bigint":         {sql: "0", expected: int64(0)},
	"col_decimal":        {sql: "239835.89", expected: testutils.Decimal("239835.89")},
	"col_real":           {sql: "0", expected: float32(0)},
	"col_bit":            {sql: "0", expected: false},
	"col_varchar":        {sql: "'filtered_val'", expected: "filtered_val"},
	"col_datetime2":      {sql: "'2021-06-15 10:00:00'", expected: arrow.Timestamp(time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC).UnixMicro())},
	"excludedColumn":     {sql: "200"},
}

// mssqlInsertQuery is the INSERT of one row into dbo.tableName: every column of mssqlSeedColumns with a literal in row,
// in the list's order.
func mssqlInsertQuery(tableName string, row map[string]string) string {
	names := make([]string, 0, len(mssqlSeedColumns))
	values := make([]string, 0, len(mssqlSeedColumns))
	for _, column := range mssqlSeedColumns {
		if row[column.name] == "" {
			continue
		}
		names = append(names, column.name)
		values = append(values, row[column.name])
	}
	return fmt.Sprintf("INSERT INTO dbo.%s (%s) VALUES (%s)", tableName, strings.Join(names, ", "), strings.Join(values, ", "))
}

// ExpectedFilteredMSSQLData is the filtered rows as synced: row 1's expected values with the filtered row's overrides
// on top (mssqlFilteredOverrides).
func ExpectedFilteredMSSQLData() map[string]interface{} {
	_, expected := mssqlOverriddenRow(mssqlFilteredOverrides)
	return expected
}

// mssqlRowKey is the column the expected rows are keyed by: the identity every row gets, numbered from 1 again
// after each drop and create.
const mssqlRowKey = "id"

// setMSSQLExpectedRows sets the rows each step of the sync suites writes: the backfill writes the seed rows 1..5,
// "insert" adds row 7, and "update" rewrites row 1.
func setMSSQLExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mssqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedMSSQLData, testutils.Keys(1, 5)),
		"insert":     testutils.RowsOf(ExpectedMSSQLData, []any{7}),
		"update":     testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
	}
}

// setMSSQLFilteredExpectedRows sets the rows each step of a sync suite writes when its filter keeps only the
// filtered rows (the decimal suite's filter_inclusive case): the backfill writes the filtered seed row 6, "insert"
// adds the filtered row 8, and "update" rewrites row 1, whose new value the filter keeps too.
func setMSSQLFilteredExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mssqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{6}),
		"insert":     testutils.RowsOf(ExpectedFilteredMSSQLData(), []any{8}),
		"update":     testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedMSSQLData, []any{1}),
	}
}

// setMSSQL2PCExpectedRows sets the rows each step of the 2PC suite writes (tests/testutils/integration/2pc.go): the
// backfill writes the seed rows 1..5, "insert" adds row 7, and "insert_2pc" adds row 9, which the sync after
// recovery writes. The recovery sync itself writes no new row. The 2PC suite runs no update.
func setMSSQL2PCExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mssqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":           testutils.RowsOf(ExpectedMSSQLData, testutils.Keys(1, 5)),
		"insert":        testutils.RowsOf(ExpectedMSSQLData, []any{7}),
		"post_recovery": testutils.RowsOf(ExpectedMSSQLData, []any{9}),
	}
}

// ExpectedMSSQLData is the base row: what every seed row and inserted row holds.
var ExpectedMSSQLData = map[string]interface{}{
	// ints
	"col_tinyint":  int32(3),
	"col_smallint": int32(5),
	"col_int":      int32(10),
	"col_bigint":   int64(19),

	// numerics
	"col_decimal": testutils.Decimal("123.50"),
	"col_numeric": testutils.Decimal("10.12500"),
	"col_float":   float64(123.5),
	"col_real":    float32(12.5),

	"col_bit": true,

	// money
	"col_smallmoney": testutils.Decimal("1.2500"),
	"col_money":      testutils.Decimal("2.5000"),

	// strings
	"col_char":     "char_val__",
	"col_varchar":  "varchar_val",
	"col_text":     "text_val",
	"col_nchar":    "nchar_val_",
	"col_nvarchar": "nvarchar_val",
	"col_ntext":    "ntext_val",

	// date/time
	"col_date":           arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_time":           "12:00:00",
	"col_smalldatetime":  arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetime":       arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetime2":      arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetimeoffset": arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"created_at":         arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),

	"col_uniqueidentifier": "123e4567-e89b-12d3-a456-426614174000",
	"col_xml":              "<xml>test</xml>",
	"col_sysname":          "sysname_val",

	"col_image":                 "CCCC",
	"col_hierarchyid":           "5ac0",
	"col_sql_variant":           "variant_base",
	"col_binary":                "ABCD",
	"col_varbinary":             "ABCDE",
	"col_tinyint_edge":          int32(0),
	"col_smallint_edge":         int32(-32768),
	"col_int_edge":              int32(-2147483648),
	"col_bigint_edge":           int64(-9223372036854775808),
	"col_decimal_38_0":          testutils.Decimal("99999999999999999999999999999999999999"),
	"col_decimal_38_38":         testutils.Decimal("0.99999999999999999999999999999999999999"),
	"col_money_edge":            testutils.Decimal("-922337203685477.5808"),
	"col_smallmoney_edge":       testutils.Decimal("-214748.3648"),
	"col_float_max":             float64(1.7976931348623157e308),
	"col_float_tiny":            float64(2.2250738585072014e-308),
	"col_real_max":              float32(3.4028234663852886e38),
	"col_date_edge":             arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_datetime_edge":         arrow.Timestamp(time.Date(1753, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_datetime2_edge":        arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_dto_edge":              arrow.Timestamp(time.Date(2024, 6, 14, 20, 30, 0, 0, time.UTC).UnixMicro()),
	"col_smalldt_edge":          arrow.Timestamp(time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_time_edge":             "00:00:00",
	"col_nvarchar_special":      "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"col_varchar_empty":         "",
	"col_nvarchar_max":          strings.Repeat("x", 20000),
	"col_bit_nullable":          nil,
	"col_null_to_val":           nil,
	"col_val_to_null":           int32(5),
	"col_null_stay":             nil,
	"col_null_bigint":           nil,
	"col_null_decimal":          nil,
	"col_null_float":            nil,
	"col_null_nvarchar":         nil,
	"col_null_date":             nil,
	"col_null_datetime2":        nil,
	"col_null_uniqueid":         nil,
	"col_val_to_null_nvarchar":  "x",
	"col_val_to_null_datetime2": arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_val_to_null_decimal":   testutils.Decimal("2.50"),
}

// ExpectedUpdatedMSSQLData is row 1 after the update step: row 1's expected values with mssqlUpdateOverrides on top.
var ExpectedUpdatedMSSQLData = func() map[string]any {
	_, expected := mssqlOverriddenRow(mssqlUpdateOverrides)
	return expected
}()

// mssqlUpdateOverrides are the columns the update step sets on row 1, with the value the destination returns for
// each: the update rewrites row 1 in place, so the updated row is row 1 with these overrides on top. The cursors and
// the excluded column are not checked.
var mssqlUpdateOverrides = map[string]mssqlOverride{
	"id_cursor":                 {sql: "100"},
	"col_cursor_decimal":        {sql: "NULL"},
	"col_bigint":                {sql: "20", expected: int64(20)},
	"col_decimal":               {sql: "543.25", expected: testutils.Decimal("543.25")},
	"col_money":                 {sql: "922337203685477.5807", expected: testutils.Decimal("922337203685477.5807")},
	"col_real":                  {sql: "321.0", expected: float32(321.0)},
	"col_bit":                   {sql: "0", expected: false},
	"col_varchar":               {sql: "'updated varchar'", expected: "updated varchar"},
	"col_datetime2":             {sql: "'2024-07-01 15:30:00.573605'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"col_datetimeoffset":        {sql: "'2024-07-01 15:30:00.573605 +00:00'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"col_uniqueidentifier":      {sql: "'00000000-0000-0000-0000-000000000000'", expected: "00000000-0000-0000-0000-000000000000"},
	"col_xml":                   {sql: "'<xml>updated</xml>'", expected: "<xml>updated</xml>"},
	"col_sysname":               {sql: "'updated_sysname'", expected: "updated_sysname"},
	"col_int_nullable":          {sql: "123", expected: int32(123)},
	"col_varchar_nullable":      {sql: "'nullable updated'", expected: "nullable updated"},
	"col_datetime2_nullable":    {sql: "'2024-07-01 15:30:00.573605'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"col_tinyint_edge":          {sql: "255", expected: int32(255)},
	"col_smallint_edge":         {sql: "32767", expected: int32(32767)},
	"col_int_edge":              {sql: "2147483647", expected: int32(2147483647)},
	"col_bigint_edge":           {sql: "9223372036854775807", expected: int64(9223372036854775807)},
	"col_decimal_38_0":          {sql: "-99999999999999999999999999999999999999", expected: testutils.Decimal("-99999999999999999999999999999999999999")},
	"col_decimal_38_38":         {sql: "-0.99999999999999999999999999999999999999", expected: testutils.Decimal("-0.99999999999999999999999999999999999999")},
	"col_money_edge":            {sql: "922337203685477.5807", expected: testutils.Decimal("922337203685477.5807")},
	"col_smallmoney_edge":       {sql: "214748.3647", expected: testutils.Decimal("214748.3647")},
	"col_float_max":             {sql: "-1.7976931348623157E+308", expected: float64(-1.7976931348623157e308)},
	"col_float_tiny":            {sql: "-2.2250738585072014E-308", expected: float64(-2.2250738585072014e-308)},
	"col_real_max":              {sql: "-3.4028234E+38", expected: float32(-3.4028234663852886e38)},
	"col_date_edge":             {sql: "'9999-12-31'", expected: arrow.Timestamp(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_datetime_edge":         {sql: "'9999-12-31 23:59:59.997'", expected: arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 997000000, time.UTC).UnixMicro())},
	"col_datetime2_edge":        {sql: "'9999-12-31 23:59:59.999999'", expected: arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro())},
	"col_dto_edge":              {sql: "'2024-06-15 10:30:00 -14:00'", expected: arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro())},
	"col_smalldt_edge":          {sql: "'2079-06-06 23:59:00'", expected: arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro())},
	"col_time_edge":             {sql: "'23:59:59'", expected: "23:59:59"},
	"col_nvarchar_special":      {sql: "N''", expected: ""},
	"col_varchar_empty":         {sql: "NULL", expected: mssqlNull},
	"col_nvarchar_max":          {sql: "N'short'", expected: "short"},
	"col_bit_nullable":          {sql: "1", expected: true},
	"col_null_to_val":           {sql: "5", expected: int32(5)},
	"col_val_to_null":           {sql: "NULL", expected: mssqlNull},
	"col_null_stay":             {sql: "NULL", expected: mssqlNull},
	"col_null_bigint":           {sql: "9223372036854775807", expected: int64(9223372036854775807)},
	"col_null_decimal":          {sql: "-1.5", expected: testutils.Decimal("-1.5000000000")},
	"col_null_float":            {sql: "1.5", expected: float64(1.5)},
	"col_null_nvarchar":         {sql: "N'x'", expected: "x"},
	"col_null_date":             {sql: "'2024-01-01'", expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_datetime2":        {sql: "'2024-01-01 00:00:00'", expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_uniqueid":         {sql: "'123e4567-e89b-12d3-a456-426614174000'", expected: "123e4567-e89b-12d3-a456-426614174000"},
	"col_val_to_null_nvarchar":  {sql: "NULL", expected: mssqlNull},
	"col_val_to_null_datetime2": {sql: "NULL", expected: mssqlNull},
	"col_val_to_null_decimal":   {sql: "NULL", expected: mssqlNull},
	"col_binary":                {sql: "0x45464748", expected: "EFGH"},
	"col_varbinary":             {sql: "0x46", expected: "F"},
	"created_at":                {sql: "'2024-07-01 15:30:00.573605'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"excludedColumn":            {sql: "102"},
}

var ExpectedMSSQLDefaultCDCColumnsSchema = map[string]string{
	"_cdc_timestamp": "timestamp",
	"_cdc_start_lsn": "string",
	"_cdc_seqval":    "string",
}

// MSSQLToDestinationSchema
var MSSQLToDestinationSchema = map[string]string{
	"id":                        "int",
	"col_tinyint":               "tinyint",
	"col_smallint":              "smallint",
	"col_int":                   "int",
	"col_bigint":                "bigint",
	"col_cursor_decimal":        "decimal(20,4)",
	"col_decimal":               "decimal(18,2)",
	"col_numeric":               "decimal(10,5)",
	"col_smallmoney":            "decimal(10,4)",
	"col_money":                 "decimal(19,4)",
	"col_float":                 "double",
	"col_real":                  "real",
	"col_bit":                   "boolean",
	"col_char":                  "string",
	"col_varchar":               "string",
	"col_text":                  "string",
	"col_nchar":                 "string",
	"col_nvarchar":              "string",
	"col_ntext":                 "string",
	"col_date":                  "timestamp",
	"col_time":                  "string",
	"col_smalldatetime":         "timestamp",
	"col_datetime":              "timestamp",
	"col_datetime2":             "timestamp",
	"col_datetimeoffset":        "timestamp",
	"col_uniqueidentifier":      "string",
	"col_xml":                   "string",
	"col_sysname":               "string",
	"col_image":                 "string",
	"col_hierarchyid":           "string",
	"col_sql_variant":           "string",
	"col_binary":                "string",
	"col_varbinary":             "string",
	"col_int_nullable":          "int",
	"col_varchar_nullable":      "string",
	"col_datetime2_nullable":    "timestamp",
	"created_at":                "timestamp",
	"col_tinyint_edge":          "tinyint",
	"col_smallint_edge":         "smallint",
	"col_int_edge":              "int",
	"col_bigint_edge":           "bigint",
	"col_decimal_38_0":          "decimal(38,0)",
	"col_decimal_38_38":         "decimal(38,38)",
	"col_money_edge":            "decimal(19,4)",
	"col_smallmoney_edge":       "decimal(10,4)",
	"col_float_max":             "double",
	"col_float_tiny":            "double",
	"col_real_max":              "real",
	"col_date_edge":             "timestamp",
	"col_datetime_edge":         "timestamp",
	"col_datetime2_edge":        "timestamp",
	"col_dto_edge":              "timestamp",
	"col_smalldt_edge":          "timestamp",
	"col_time_edge":             "string",
	"col_nvarchar_special":      "string",
	"col_varchar_empty":         "string",
	"col_nvarchar_max":          "string",
	"col_bit_nullable":          "boolean",
	"col_null_to_val":           "int",
	"col_val_to_null":           "int",
	"col_null_stay":             "int",
	"col_null_bigint":           "bigint",
	"col_null_decimal":          "decimal(38,10)",
	"col_null_float":            "double",
	"col_null_nvarchar":         "string",
	"col_null_date":             "timestamp",
	"col_null_datetime2":        "timestamp",
	"col_null_uniqueid":         "string",
	"col_val_to_null_nvarchar":  "string",
	"col_val_to_null_datetime2": "timestamp",
	"col_val_to_null_decimal":   "decimal(18,2)",
}

// MSSQLTypeMapping maps the source types MSSQLToDestinationSchema declare to the type they land as in
// the destination. A declared type missing here fails the suite with "No mapping defined".
var MSSQLTypeMapping = map[string]string{
	"bigint":         "bigint",
	"boolean":        "boolean",
	"decimal(10,4)":  "decimal(10,4)",
	"decimal(10,5)":  "decimal(10,5)",
	"decimal(18,2)":  "decimal(18,2)",
	"decimal(19,4)":  "decimal(19,4)",
	"decimal(20,4)":  "decimal(20,4)",
	"decimal(38,0)":  "decimal(38,0)",
	"decimal(38,38)": "decimal(38,38)",
	"decimal(38,10)": "decimal(38,10)",
	"double":         "double",
	"int":            "int",
	"real":           "float",
	"smallint":       "int",
	"string":         "string",
	"timestamp":      "timestamp",
	"tinyint":        "int",
}
