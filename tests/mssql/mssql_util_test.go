package mssql

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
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
		insertTwo := fmt.Sprintf(`
			INSERT INTO dbo.%s (
				id_cursor, col_cursor_decimal,
				col_tinyint, col_smallint, col_int, col_bigint,
				col_decimal, col_numeric, col_smallmoney, col_money,
				col_float, col_real, col_bit,
				col_char, col_varchar, col_text, col_nchar, col_nvarchar, col_ntext,
				col_date, col_time, col_smalldatetime, col_datetime, col_datetime2, col_datetimeoffset,
				col_uniqueidentifier,
				col_xml, col_sysname,
				col_image, col_hierarchyid, col_sql_variant,
				col_int_nullable, col_varchar_nullable, col_datetime2_nullable,
				col_tinyint_edge, col_smallint_edge, col_int_edge, col_bigint_edge, col_decimal_38_0, col_decimal_38_38, col_money_edge, col_smallmoney_edge, col_float_max, col_float_tiny, col_real_max, col_date_edge, col_datetime_edge, col_datetime2_edge, col_dto_edge, col_smalldt_edge, col_time_edge, col_nvarchar_special, col_varchar_empty, col_nvarchar_max, col_bit_nullable, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_decimal, col_null_float, col_null_nvarchar, col_null_date, col_null_datetime2, col_null_uniqueid, col_val_to_null_nvarchar, col_val_to_null_datetime2, col_val_to_null_decimal,
				col_binary, col_varbinary,
				created_at
			) VALUES (
				7, 7,
				3, 5, 10, 19,
				123.50, 10.12500, 1.2500, 2.5000,
				123.50, 12.50, 1,
				'char_val__', 'varchar_val', 'text_val', N'nchar_val_', N'nvarchar_val', N'ntext_val',
				'2023-01-01', '12:00:00', '2023-01-01 12:00:00', '2023-01-01 12:00:00',
				'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605 +00:00',
				'123e4567-e89b-12d3-a456-426614174000',
				'<xml>test</xml>', 'sysname_val',
				0x43434343,
				hierarchyid::Parse('/1/1/'), CAST('variant_base' AS sql_variant),
				NULL, NULL, NULL,
				0, -32768, -2147483648, -9223372036854775808, 99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999, -922337203685477.5808, -214748.3648, 1.7976931348623157E+308, 2.2250738585072014E-308, 3.4028234E+38, '0001-01-01', '1753-01-01 00:00:00', '0001-01-01 00:00:00', '2024-06-15 10:30:00 +14:00', '1900-01-01 00:00:00', '00:00:00', N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉', '', REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000), NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, N'x', '2023-01-01 00:00:00', 2.50,
				0x41424344, 0x4142434445,
				'2023-01-01 12:00:00.573605'
			);
		`, integrationTestTable)
		_, err2 := db.ExecContext(ctx, insertTwo)
		require.NoError(t, err2, "failed to insert CDC row (insert_2pc)")

	case "update":
		updateCDCRow(ctx, t, db, integrationTestTable, "updated varchar")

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
	case "add", "insert", "insert_2pc", "update", "delete":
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
	insertOne := fmt.Sprintf(`
		INSERT INTO dbo.%s (
			id_cursor, col_cursor_decimal,
			col_tinyint, col_smallint, col_int, col_bigint,
			col_decimal, col_numeric, col_smallmoney, col_money,
			col_float, col_real, col_bit,
			col_char, col_varchar, col_text, col_nchar, col_nvarchar, col_ntext,
			col_date, col_time, col_smalldatetime, col_datetime, col_datetime2, col_datetimeoffset,
			col_uniqueidentifier,
			col_xml, col_sysname,
			col_image, col_hierarchyid, col_sql_variant,
			col_int_nullable, col_varchar_nullable, col_datetime2_nullable,
			col_tinyint_edge, col_smallint_edge, col_int_edge, col_bigint_edge, col_decimal_38_0, col_decimal_38_38, col_money_edge, col_smallmoney_edge, col_float_max, col_float_tiny, col_real_max, col_date_edge, col_datetime_edge, col_datetime2_edge, col_dto_edge, col_smalldt_edge, col_time_edge, col_nvarchar_special, col_varchar_empty, col_nvarchar_max, col_bit_nullable, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_decimal, col_null_float, col_null_nvarchar, col_null_date, col_null_datetime2, col_null_uniqueid, col_val_to_null_nvarchar, col_val_to_null_datetime2, col_val_to_null_decimal,
			col_binary, col_varbinary,
			created_at,
			excludedColumn
		) VALUES (
			6, 6,
			3, 5, 10, 19,
			123.50, 10.12500, 1.2500, 2.5000,
			123.50, 12.50, 1,
			'char_val__', '%[2]s', 'text_val', N'nchar_val_', N'nvarchar_val', N'ntext_val',
			'2023-01-01', '12:00:00', '2023-01-01 12:00:00', '2023-01-01 12:00:00',
			'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605 +00:00',
			'123e4567-e89b-12d3-a456-426614174000',
			'<xml>test</xml>', 'sysname_val',
			0x43434343,
			hierarchyid::Parse('/1/1/'), CAST('variant_base' AS sql_variant),
			NULL, NULL, NULL,
			0, -32768, -2147483648, -9223372036854775808, 99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999, -922337203685477.5808, -214748.3648, 1.7976931348623157E+308, 2.2250738585072014E-308, 3.4028234E+38, '0001-01-01', '1753-01-01 00:00:00', '0001-01-01 00:00:00', '2024-06-15 10:30:00 +14:00', '1900-01-01 00:00:00', '00:00:00', N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉', '', REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000), NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, N'x', '2023-01-01 00:00:00', 2.50,
			0x41424344, 0x4142434445,
			'2023-01-01 12:00:00.573605',
			101
		);
	`, tableName, varcharVal)
	_, err := db.ExecContext(ctx, insertOne)
	require.NoError(t, err, "failed to insert CDC row")

	filteredQuery := fmt.Sprintf(`
		INSERT INTO dbo.%s (
				id_cursor, col_cursor_decimal,
				col_tinyint, col_smallint, col_int, col_bigint,
				col_decimal, col_numeric, col_smallmoney, col_money,
				col_float, col_real, col_bit,
				col_char, col_varchar, col_text, col_nchar, col_nvarchar, col_ntext,
				col_date, col_time, col_smalldatetime, col_datetime, col_datetime2, col_datetimeoffset,
				col_uniqueidentifier,
				col_xml, col_sysname,
				col_image, col_hierarchyid, col_sql_variant,
				col_int_nullable, col_varchar_nullable, col_datetime2_nullable,
				col_tinyint_edge, col_smallint_edge, col_int_edge, col_bigint_edge, col_decimal_38_0, col_decimal_38_38, col_money_edge, col_smallmoney_edge, col_float_max, col_float_tiny, col_real_max, col_date_edge, col_datetime_edge, col_datetime2_edge, col_dto_edge, col_smalldt_edge, col_time_edge, col_nvarchar_special, col_varchar_empty, col_nvarchar_max, col_bit_nullable, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_decimal, col_null_float, col_null_nvarchar, col_null_date, col_null_datetime2, col_null_uniqueid, col_val_to_null_nvarchar, col_val_to_null_datetime2, col_val_to_null_decimal,
				col_binary, col_varbinary,
				created_at,
				excludedColumn
			) VALUES (
				6, 9999999999999999.9999,
				3, 5, 10, 19,
				239835.89, 10.12500, 1.2500, 2.5000,
				123.50, 12.50, 1,
				'char_val__', 'varchar_val', 'text_val', N'nchar_val_', N'nvarchar_val', N'ntext_val',
				'2023-01-01', '12:00:00', '2023-01-01 12:00:00', '2023-01-01 12:00:00',
				'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605 +00:00',
				'123e4567-e89b-12d3-a456-426614174000',
				'<xml>test</xml>', 'sysname_val',
				0x43434343,
				hierarchyid::Parse('/1/1/'), CAST('variant_base' AS sql_variant),
				NULL, NULL, NULL,
				0, -32768, -2147483648, -9223372036854775808, 99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999, -922337203685477.5808, -214748.3648, 1.7976931348623157E+308, 2.2250738585072014E-308, 3.4028234E+38, '0001-01-01', '1753-01-01 00:00:00', '0001-01-01 00:00:00', '2024-06-15 10:30:00 +14:00', '1900-01-01 00:00:00', '00:00:00', N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉', '', REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000), NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, N'x', '2023-01-01 00:00:00', 2.50,
				0x41424344, 0x4142434445,
				'2023-01-01 12:00:00.573605',
				101
		);
	`, tableName)
	_, err = db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "failed to insert filtered CDC row")
}

// updateCDCRow updates the row the CDC update case syncs, with updatedVarchar in col_varchar.
func updateCDCRow(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, updatedVarchar string) {
	t.Helper()
	updateRow := fmt.Sprintf(`
		UPDATE dbo.%s SET
			id_cursor = 100,
			col_cursor_decimal = NULL,
			col_bigint = 20,
			col_decimal = 543.25,
			col_money = 922337203685477.5807,
			col_real = 321.0,
			col_bit = 0,
			col_varchar = '%[2]s',
			col_datetime2 = '2024-07-01 15:30:00.573605',
			col_datetimeoffset = '2024-07-01 15:30:00.573605 +00:00',
			col_uniqueidentifier = '00000000-0000-0000-0000-000000000000',
			col_xml = '<xml>updated</xml>',
			col_sysname = 'updated_sysname',
			col_int_nullable = 123,
			col_varchar_nullable = 'nullable updated',
			col_datetime2_nullable = '2024-07-01 15:30:00.573605',
			col_tinyint_edge = 255,
			col_smallint_edge = 32767,
			col_int_edge = 2147483647,
			col_bigint_edge = 9223372036854775807,
			col_decimal_38_0 = -99999999999999999999999999999999999999,
			col_decimal_38_38 = -0.99999999999999999999999999999999999999,
			col_money_edge = 922337203685477.5807,
			col_smallmoney_edge = 214748.3647,
			col_float_max = -1.7976931348623157E+308,
			col_float_tiny = -2.2250738585072014E-308,
			col_real_max = -3.4028234E+38,
			col_date_edge = '9999-12-31',
			col_datetime_edge = '9999-12-31 23:59:59.997',
			col_datetime2_edge = '9999-12-31 23:59:59.999999',
			col_dto_edge = '2024-06-15 10:30:00 -14:00',
			col_smalldt_edge = '2079-06-06 23:59:00',
			col_time_edge = '23:59:59',
			col_nvarchar_special = N'',
			col_varchar_empty = NULL,
			col_nvarchar_max = N'short',
			col_bit_nullable = 1,
			col_null_to_val = 5,
			col_val_to_null = NULL,
			col_null_stay = NULL,
			col_null_bigint = 9223372036854775807,
			col_null_decimal = -1.5,
			col_null_float = 1.5,
			col_null_nvarchar = N'x',
			col_null_date = '2024-01-01',
			col_null_datetime2 = '2024-01-01 00:00:00',
			col_null_uniqueid = '123e4567-e89b-12d3-a456-426614174000',
			col_val_to_null_nvarchar = NULL,
			col_val_to_null_datetime2 = NULL,
			col_val_to_null_decimal = NULL,
			col_binary = 0x45464748,
			col_varbinary = 0x46,
			created_at = '2024-07-01 15:30:00.573605',
			excludedColumn = 102
		WHERE id = 1;
	`, tableName, updatedVarchar)
	_, err := db.ExecContext(ctx, updateRow)
	require.NoError(t, err, "failed to update CDC row")
}

func insertTestData(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, varcharVal string) {
	t.Helper()
	for i := 1; i <= 5; i++ {
		query := fmt.Sprintf(`
			INSERT INTO dbo.%s (
				id_cursor, col_cursor_decimal,
				col_tinyint, col_smallint, col_int, col_bigint,
				col_decimal, col_numeric, col_smallmoney, col_money,
				col_float, col_real, col_bit,
				col_char, col_varchar, col_text, col_nchar, col_nvarchar, col_ntext,
				col_date, col_time, col_smalldatetime, col_datetime, col_datetime2, col_datetimeoffset,
				col_uniqueidentifier,
				col_xml, col_sysname,
				col_image, col_hierarchyid, col_sql_variant,
				col_int_nullable, col_varchar_nullable, col_datetime2_nullable,
				col_tinyint_edge, col_smallint_edge, col_int_edge, col_bigint_edge, col_decimal_38_0, col_decimal_38_38, col_money_edge, col_smallmoney_edge, col_float_max, col_float_tiny, col_real_max, col_date_edge, col_datetime_edge, col_datetime2_edge, col_dto_edge, col_smalldt_edge, col_time_edge, col_nvarchar_special, col_varchar_empty, col_nvarchar_max, col_bit_nullable, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_decimal, col_null_float, col_null_nvarchar, col_null_date, col_null_datetime2, col_null_uniqueid, col_val_to_null_nvarchar, col_val_to_null_datetime2, col_val_to_null_decimal,
				col_binary, col_varbinary,
				created_at,
				excludedColumn
			) VALUES (
				%[2]d, %[2]d,
				3, 5, 10, 19,
				123.50, 10.12500, 1.2500, 2.5000,
				123.50, 12.50, 1,
				'char_val__', '%[3]s', 'text_val', N'nchar_val_', N'nvarchar_val', N'ntext_val',
				'2023-01-01', '12:00:00', '2023-01-01 12:00:00', '2023-01-01 12:00:00',
				'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605 +00:00',
				'123e4567-e89b-12d3-a456-426614174000',
				'<xml>test</xml>', 'sysname_val',
				0x43434343,
				hierarchyid::Parse('/1/1/'), CAST('variant_base' AS sql_variant),
				NULL, NULL, NULL,
				0, -32768, -2147483648, -9223372036854775808, 99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999, -922337203685477.5808, -214748.3648, 1.7976931348623157E+308, 2.2250738585072014E-308, 3.4028234E+38, '0001-01-01', '1753-01-01 00:00:00', '0001-01-01 00:00:00', '2024-06-15 10:30:00 +14:00', '1900-01-01 00:00:00', '00:00:00', N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉', '', REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000), NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, N'x', '2023-01-01 00:00:00', 2.50,
				0x41424344, 0x4142434445,
				'2023-01-01 12:00:00.573605',
				100
			);
		`, tableName, i, varcharVal)
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
	// insert a filtered row: every suite's base filter drops its col_decimal, the decimal filter suites keep it
	filteredQuery := fmt.Sprintf(`
		INSERT INTO dbo.%s (
			id_cursor, col_cursor_decimal,
			col_tinyint, col_smallint, col_int, col_bigint,
			col_decimal, col_numeric, col_smallmoney, col_money,
			col_float, col_real, col_bit,
			col_char, col_varchar, col_text, col_nchar, col_nvarchar, col_ntext,
			col_date, col_time, col_smalldatetime, col_datetime, col_datetime2, col_datetimeoffset,
			col_uniqueidentifier,
			col_xml, col_sysname,
			col_image, col_hierarchyid, col_sql_variant,
			col_int_nullable, col_varchar_nullable, col_datetime2_nullable,
				col_tinyint_edge, col_smallint_edge, col_int_edge, col_bigint_edge, col_decimal_38_0, col_decimal_38_38, col_money_edge, col_smallmoney_edge, col_float_max, col_float_tiny, col_real_max, col_date_edge, col_datetime_edge, col_datetime2_edge, col_dto_edge, col_smalldt_edge, col_time_edge, col_nvarchar_special, col_varchar_empty, col_nvarchar_max, col_bit_nullable, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_decimal, col_null_float, col_null_nvarchar, col_null_date, col_null_datetime2, col_null_uniqueid, col_val_to_null_nvarchar, col_val_to_null_datetime2, col_val_to_null_decimal,
			col_binary, col_varbinary,
			created_at,
			excludedColumn
		) VALUES (
			-1, -1,
			3, 5, 10, 19,
			239835.89, 10.12500, 1.2500, 2.5000,
			123.50, 12.50, 1,
			'char_val__', 'varchar_val', 'text_val', N'nchar_val_', N'nvarchar_val', N'ntext_val',
			'2023-01-01', '12:00:00', '2023-01-01 12:00:00', '2023-01-01 12:00:00',
			'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605 +00:00',
			'123e4567-e89b-12d3-a456-426614174000',
			'<xml>test</xml>', 'sysname_val',
			0x43434343,
			hierarchyid::Parse('/1/1/'), CAST('variant_base' AS sql_variant),
			NULL, NULL, NULL,
			0, -32768, -2147483648, -9223372036854775808, 99999999999999999999999999999999999999, 0.99999999999999999999999999999999999999, -922337203685477.5808, -214748.3648, 1.7976931348623157E+308, 2.2250738585072014E-308, 3.4028234E+38, '0001-01-01', '1753-01-01 00:00:00', '0001-01-01 00:00:00', '2024-06-15 10:30:00 +14:00', '1900-01-01 00:00:00', '00:00:00', N'line1' + NCHAR(10) + N'line2' + NCHAR(9) + N'tab "q" ''s'' \ back 世界🎉', '', REPLICATE(CAST(N'x' AS NVARCHAR(MAX)), 20000), NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, N'x', '2023-01-01 00:00:00', 2.50,
			0x41424344, 0x4142434445,
			'2023-01-01 12:00:00.573605',
			200
		);
	`, tableName)
	_, err := db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// ExpectedFilteredMSSQLData is the filtered rows as synced: the base rows with the col_decimal that
// fails the base filter.
func ExpectedFilteredMSSQLData() map[string]interface{} {
	data := maps.Clone(ExpectedMSSQLData)
	data["col_decimal"] = testutils.Decimal("239835.89")
	return data
}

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

var ExpectedUpdatedMSSQLData = map[string]interface{}{
	// ints
	"col_tinyint":  int32(3),
	"col_smallint": int32(5),
	"col_int":      int32(10),
	"col_bigint":   int64(20),

	// numerics
	"col_decimal": testutils.Decimal("543.25"),
	"col_numeric": testutils.Decimal("10.12500"),
	"col_float":   float64(123.5),
	"col_real":    float32(321.0),

	// misc primitives
	"col_bit": false,

	// money
	"col_smallmoney": testutils.Decimal("1.2500"),
	"col_money":      testutils.Decimal("922337203685477.5807"),

	// strings
	"col_char":     "char_val__",
	"col_varchar":  "updated varchar",
	"col_text":     "text_val",
	"col_nchar":    "nchar_val_",
	"col_nvarchar": "nvarchar_val",
	"col_ntext":    "ntext_val",

	// date/time
	"col_date":           arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_time":           "12:00:00",
	"col_smalldatetime":  arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetime":       arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetime2":      arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_datetimeoffset": arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),

	"col_uniqueidentifier": "00000000-0000-0000-0000-000000000000",
	"col_xml":              "<xml>updated</xml>",
	"col_sysname":          "updated_sysname",

	"col_image":       "CCCC",
	"col_hierarchyid": "5ac0",
	"col_sql_variant": "variant_base",
	"col_binary":      "EFGH",
	"col_varbinary":   "F",

	"col_int_nullable":       int32(123),
	"col_varchar_nullable":   "nullable updated",
	"col_datetime2_nullable": arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),

	"created_at":                arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_tinyint_edge":          int32(255),
	"col_smallint_edge":         int32(32767),
	"col_int_edge":              int32(2147483647),
	"col_bigint_edge":           int64(9223372036854775807),
	"col_decimal_38_0":          testutils.Decimal("-99999999999999999999999999999999999999"),
	"col_decimal_38_38":         testutils.Decimal("-0.99999999999999999999999999999999999999"),
	"col_money_edge":            testutils.Decimal("922337203685477.5807"),
	"col_smallmoney_edge":       testutils.Decimal("214748.3647"),
	"col_float_max":             float64(-1.7976931348623157e308),
	"col_float_tiny":            float64(-2.2250738585072014e-308),
	"col_real_max":              float32(-3.4028234663852886e38),
	"col_date_edge":             arrow.Timestamp(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_datetime_edge":         arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 997000000, time.UTC).UnixMicro()),
	"col_datetime2_edge":        arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro()),
	"col_dto_edge":              arrow.Timestamp(time.Date(2024, 6, 16, 0, 30, 0, 0, time.UTC).UnixMicro()),
	"col_smalldt_edge":          arrow.Timestamp(time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC).UnixMicro()),
	"col_time_edge":             "23:59:59",
	"col_nvarchar_special":      "",
	"col_varchar_empty":         nil,
	"col_nvarchar_max":          "short",
	"col_bit_nullable":          true,
	"col_null_to_val":           int32(5),
	"col_val_to_null":           nil,
	"col_null_stay":             nil,
	"col_null_bigint":           int64(9223372036854775807),
	"col_null_decimal":          testutils.Decimal("-1.5000000000"),
	"col_null_float":            float64(1.5),
	"col_null_nvarchar":         "x",
	"col_null_date":             arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_null_datetime2":        arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_null_uniqueid":         "123e4567-e89b-12d3-a456-426614174000",
	"col_val_to_null_nvarchar":  nil,
	"col_val_to_null_datetime2": nil,
	"col_val_to_null_decimal":   nil,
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
