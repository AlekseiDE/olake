package mysql

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

// performanceCDCStreams is the CDC stream set the performance suite drives, shared between the
// performance.TestHandler config and the perf operations below.
var performanceCDCStreams = []string{"trips_cdc", "fhv_trips_cdc"}

// ddlNoise is the writer ddl-noise-start runs on a table no stream captures, until ddl-noise-stop.
// stop is nil once stopped, so a second ddl-noise-stop (the deferred one) does nothing.
var ddlNoise struct {
	stop, done chan struct{}
}

// ddlTables are every table the DDL suite creates, shadow and scratch tables included.
var ddlTables = []string{
	integration.DDLBacklogTable, integration.DDLSwapTable, "_ddl_swap_gho", "_ddl_swap_del",
	"ddl_other", "ddl_geo", "ddl_noise",
}

// seedColumn is one column of the suite's table: its definition and its SQL literal in standard row 1. Every other
// row is row 1 with overrides on top (mysqlStandardRow, mysqlFilteredOverrides, mysqlUpdateOverrides); a column whose
// value is "" is left out of the INSERT, so it takes its default.
type seedColumn struct {
	name     string
	datatype string
	value    string
}

func (c seedColumn) definition() string { return c.name + " " + c.datatype }

var seedColumns = []seedColumn{
	{name: "id", datatype: "INT UNSIGNED NOT NULL AUTO_INCREMENT", value: ""},
	{name: "id_bigint", datatype: "BIGINT", value: "123456789012345"},
	{name: "id_int", datatype: "INT", value: "100"},
	{name: "id_cursor", datatype: "INT", value: ""},
	{name: "id_cursor_binary", datatype: "BINARY(16)", value: ""},
	{name: "id_cursor_decimal", datatype: "DECIMAL(20,4)", value: ""},
	{name: "id_int_unsigned", datatype: "INT UNSIGNED", value: "4294967295"},
	{name: "id_integer", datatype: "INT", value: "102"},
	{name: "id_integer_unsigned", datatype: "INT UNSIGNED", value: "4294967294"},
	{name: "id_mediumint", datatype: "MEDIUMINT", value: "5001"},
	{name: "id_mediumint_unsigned", datatype: "MEDIUMINT UNSIGNED", value: "5002"},
	{name: "id_smallint", datatype: "SMALLINT", value: "101"},
	{name: "id_smallint_unsigned", datatype: "SMALLINT UNSIGNED", value: "102"},
	{name: "id_tinyint", datatype: "TINYINT", value: "50"},
	{name: "id_tinyint_unsigned", datatype: "TINYINT UNSIGNED", value: "51"},
	{name: "id_tinyint_unsigned_max", datatype: "TINYINT UNSIGNED", value: "255"},
	{name: "id_smallint_unsigned_max", datatype: "SMALLINT UNSIGNED", value: "65535"},
	{name: "id_mediumint_unsigned_max", datatype: "MEDIUMINT UNSIGNED", value: "16777215"},
	{name: "id_mediumint_unsigned_signbit", datatype: "MEDIUMINT UNSIGNED", value: "8388608"},
	{name: "id_int_unsigned_max", datatype: "INT UNSIGNED", value: "4294967295"},
	{name: "price_decimal", datatype: "DECIMAL(18,4)", value: "123.45"},
	{name: "amount_decimal_9_2", datatype: "DECIMAL(9,2)", value: "5330197.27"},
	// every digit of an UNSIGNED DECIMAL, which go-sql-driver reports a digit short on JDBC reads
	{name: "amount_decimal_unsigned", datatype: "DECIMAL(10,2) UNSIGNED", value: "99999999.99"},
	// iceberg decimals hold 38 digits at any scale; a wider DECIMAL lands as a double
	{name: "amount_decimal_20_15", datatype: "DECIMAL(20,15)", value: "12345.123456789012345"},
	{name: "amount_decimal_38_30", datatype: "DECIMAL(38,30)", value: "12345678.123456789012345678901234567890"},
	{name: "amount_decimal_39_0", datatype: "DECIMAL(39,0)", value: "123456789012345678901234567890123456789"},
	{name: "amount_decimal_65_30", datatype: "DECIMAL(65,30)", value: "12345678901234567890123456789012345.123456789012345678901234567890"},
	{name: "price_double", datatype: "DOUBLE", value: "123.456"},
	{name: "price_double_precision", datatype: "DOUBLE", value: "123.456"},
	{name: "price_float", datatype: "FLOAT", value: "123.45"},
	{name: "price_numeric", datatype: "DECIMAL(10,2)", value: "123.45"},
	{name: "price_real", datatype: "DOUBLE", value: "123.456"},
	{name: "name_char", datatype: "CHAR(50)", value: "'c'"},
	{name: "name_varchar", datatype: "VARCHAR(100)", value: "'varchar_val'"},
	{name: "name_text", datatype: "TEXT", value: "'text_val'"},
	{name: "name_tinytext", datatype: "TINYTEXT", value: "'tinytext_val'"},
	{name: "name_mediumtext", datatype: "MEDIUMTEXT", value: "'mediumtext_val'"},
	{name: "name_longtext", datatype: "LONGTEXT", value: "'longtext_val'"},
	{name: "created_date", datatype: "DATETIME(6)", value: "'2023-01-01 12:00:00.573605'"},
	{name: "created_timestamp", datatype: "TIMESTAMP(6) NULL", value: "'2023-01-01 12:00:00.573605'"},
	{name: "is_active", datatype: "TINYINT(1)", value: "1"},
	{name: "long_varchar", datatype: "MEDIUMTEXT", value: "'long_varchar_val'"},
	{name: "name_bool", datatype: "TINYINT(1) DEFAULT '1'", value: "1"},
	{name: "status", datatype: "ENUM('active','inactive','pending') DEFAULT NULL", value: "'active'"},
	{name: "priority", datatype: "ENUM('low','medium','high') DEFAULT 'low'", value: "'high'"},
	{name: "name_ucs2", datatype: "VARCHAR(100) CHARACTER SET ucs2", value: "'ucs2_val'"},
	{name: "name_utf16le", datatype: "VARCHAR(100) CHARACTER SET utf16le", value: "'utf16le_val'"},
	{name: "name_latin1_cp1252", datatype: "VARCHAR(100) CHARACTER SET latin1", value: "'" + latin1Cp1252Value + "'"},
	{name: "text_latin1_cp1252", datatype: "TEXT CHARACTER SET latin1", value: "'" + latin1Cp1252Value + "'"},
	{name: "grade", datatype: "ENUM('naïve','café','résumé') CHARACTER SET latin1", value: "'naïve'"},
	{name: "name_latin1", datatype: "VARCHAR(100) CHARACTER SET latin1", value: "'latin1_val'"},
	{name: "permissions", datatype: "SET('read','write','execute') CHARACTER SET latin1 DEFAULT NULL", value: "'read,write'"},
	{name: "id_bigint_unsigned", datatype: "BIGINT UNSIGNED", value: "5003"},
	{name: "id_bigint_unsigned_signbit", datatype: "BIGINT UNSIGNED", value: "9223372036854775808"},
	{name: "id_bigint_unsigned_max", datatype: "BIGINT UNSIGNED", value: "18446744073709551615"},
	{name: "tags", datatype: "SET('sports','music','gaming','reading') DEFAULT NULL", value: "'sports,reading'"},
	// binary columns carry bytes that are not valid UTF-8 on purpose; the update writes a short
	// BINARY(16) value so the binlog path has to restore MySQL's 0x00 padding
	{name: "data_fixed_binary", datatype: "BINARY(16)", value: "X'123E4567E89B12D3A456426614174000'"},
	{name: "data_varbinary", datatype: "VARBINARY(64)", value: "X'00FF10FE'"},
	{name: "data_blob", datatype: "BLOB", value: "X'89504E470D0A1A0A'"},
	// valid UTF-8: so older mysql versions can assert the string behavior for compatibility
	{name: "data_fixed_binary_utf8", datatype: "BINARY(8)", value: "X'6F6C616B65313233'"},
	{name: "id_tinyint_edge", datatype: "TINYINT", value: "-128"},
	{name: "id_smallint_edge", datatype: "SMALLINT", value: "-32768"},
	{name: "id_mediumint_edge", datatype: "MEDIUMINT", value: "-8388608"},
	{name: "id_int_edge", datatype: "INT", value: "-2147483648"},
	{name: "id_bigint_edge", datatype: "BIGINT", value: "-9223372036854775808"},
	{name: "col_year", datatype: "YEAR", value: "1901"},
	{name: "col_date_edge", datatype: "DATE", value: `'1000-01-01'`},
	{name: "col_datetime_edge", datatype: "DATETIME(6)", value: `'1000-01-01 00:00:00'`},
	// TIMESTAMP's smallest value, 1970-01-01 00:00:01 UTC, as the server's zone (IST) spells it
	{name: "col_timestamp_edge", datatype: "TIMESTAMP(6) NULL", value: `'1970-01-01 05:30:01'`},
	{name: "price_double_max", datatype: "DOUBLE", value: "1.7976931348623157e308"},
	{name: "price_double_tiny", datatype: "DOUBLE", value: "2.2250738585072014e-308"},
	{name: "price_double_negzero", datatype: "DOUBLE", value: "-0"},
	{name: "price_float_max", datatype: "FLOAT", value: "3.4e38"},
	{name: "col_decimal_neg", datatype: "DECIMAL(18,4)", value: "-99999999999999.9999"},
	{name: "name_text_special", datatype: "TEXT CHARACTER SET utf8mb4", value: `'line1\nline2\ttab "q" ''s'' \\ back 世界🎉'`},
	{name: "name_text_empty", datatype: "TEXT", value: `''`},
	{name: "name_longtext_big", datatype: "LONGTEXT", value: `REPEAT('x', 100000)`},
	{name: "col_null_to_val", datatype: "INT", value: ""},
	{name: "col_val_to_null", datatype: "INT", value: "5"},
	{name: "col_null_stay", datatype: "INT", value: ""},
	{name: "col_null_tinyint", datatype: "TINYINT", value: ""},
	{name: "col_null_decimal", datatype: "DECIMAL(18,4)", value: ""},
	{name: "col_null_double", datatype: "DOUBLE", value: ""},
	{name: "col_null_text", datatype: "TEXT", value: ""},
	{name: "col_null_varchar", datatype: "VARCHAR(100)", value: ""},
	{name: "col_null_date", datatype: "DATE", value: ""},
	{name: "col_null_datetime", datatype: "DATETIME(6)", value: ""},
	{name: "col_null_timestamp", datatype: "TIMESTAMP(6) NULL", value: ""},
	{name: "col_null_enum", datatype: "ENUM('a','b') DEFAULT NULL", value: ""},
	{name: "col_null_blob", datatype: "BLOB", value: ""},
	{name: "col_val_to_null_text", datatype: "TEXT", value: `'x'`},
	{name: "col_val_to_null_datetime", datatype: "DATETIME(6)", value: `'2023-01-01 00:00:00'`},
	{name: "col_val_to_null_decimal", datatype: "DECIMAL(18,4)", value: "2.5"},
	{name: "col_bit", datatype: "BIT(8)", value: "b'10101010'"},
	{name: "col_point", datatype: "POINT", value: "ST_GeomFromText('POINT(1 2)')"},
	{name: "col_time", datatype: "TIME(6)", value: `'12:34:56.123456'`},
	// fractional second precisions besides 6: 0 and 3 (the binlog holds 0, 2 and 3 fraction bytes for precision 0, 3 and 6)
	{name: "col_datetime_fsp0", datatype: "DATETIME", value: `'2023-01-01 12:00:01'`},
	{name: "col_datetime_fsp3", datatype: "DATETIME(3)", value: `'2023-01-01 12:00:00.573'`},
	{name: "col_timestamp_fsp0", datatype: "TIMESTAMP NULL", value: `'2023-01-01 12:00:01'`},
	{name: "col_timestamp_fsp3", datatype: "TIMESTAMP(3) NULL", value: `'2023-01-01 12:00:00.573'`},
	{name: "col_time_fsp0", datatype: "TIME", value: `'12:34:56'`},
	{name: "col_tinyblob", datatype: "TINYBLOB", value: `X'00FF01'`},
	{name: "col_mediumblob", datatype: "MEDIUMBLOB", value: `X'89504E47'`},
	{name: "col_longblob", datatype: "LONGBLOB", value: `X'DEADBEEF'`},
	{name: "col_geometry", datatype: "GEOMETRY", value: `ST_GeomFromText('POINT(5 6)')`},
	{name: "col_linestring", datatype: "LINESTRING", value: `ST_GeomFromText('LINESTRING(0 0,1 1)')`},
	{name: "col_polygon", datatype: "POLYGON", value: `ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0))')`},
	{name: "col_multipoint", datatype: "MULTIPOINT", value: `ST_GeomFromText('MULTIPOINT(0 0,1 1)')`},
	{name: "col_multilinestring", datatype: "MULTILINESTRING", value: `ST_GeomFromText('MULTILINESTRING((0 0,1 1),(2 2,3 3))')`},
	{name: "col_multipolygon", datatype: "MULTIPOLYGON", value: `ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)))')`},
	{name: "col_geomcollection", datatype: "GEOMETRYCOLLECTION", value: `ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))')`},
	{name: "excludedColumn", datatype: "INT", value: ""},
}

// seedColumnTypes derives every seed column's type tags, excluded ones included, so a data_types
// rule in compatibility_rules.json follows a seed edit with nothing to declare.
func seedColumnTypes() map[string][]string {
	types := make(map[string][]string, len(seedColumns))
	for _, col := range seedColumns {
		types[col.name] = testutils.DataTypeTags(col.datatype)
	}
	return types
}

func filterSeedColumns(t *testing.T, excluded []string) []seedColumn {
	t.Helper()
	names := make([]string, 0, len(seedColumns))
	for _, col := range seedColumns {
		names = append(names, col.name)
	}
	drop, err := testutils.SeedColumnsExcluded(excluded, names)
	require.NoError(t, err, "mysql seed exclusion")

	kept := make([]seedColumn, 0, len(seedColumns))
	for _, col := range seedColumns {
		if !drop[col.name] {
			kept = append(kept, col)
		}
	}
	return kept
}

// binaryCursor is the id_cursor_binary value of row n
func binaryCursor(n int) string {
	return fmt.Sprintf("X'FF%02X'", n+4)
}

// binaryCursorOlakeID is the _olake_id of row n when id_cursor_binary is the primary key: the hex
// of the BINARY(16) value MySQL stores, padding included. A binlog row image drops that padding, so
// the id only matches on both backfill and CDC when the driver restores it before hashing.
func binaryCursorOlakeID(n int) string {
	return fmt.Sprintf("ff%02x%s", n+4, strings.Repeat("00", 14))
}

// seedPrimaryKey is the column the suite keys its table on: the table's PrimaryKey, else id. The
// table is looked up in conf.Tables, which every suite sets.
func seedPrimaryKey(conf *testutils.TestConfig, tableKey string) string {
	if spec := conf.Tables[tableKey]; spec != nil && spec.PrimaryKey != "" {
		return spec.PrimaryKey
	}
	return "id"
}

// createTableQuery keys the table on primaryKey; id stays uniquely indexed either way, since its
// AUTO_INCREMENT needs a key and every DML below addresses rows by it.
func createTableQuery(table string, cols []seedColumn, primaryKey string) string {
	defs := make([]string, 0, len(cols)+2)
	for _, col := range cols {
		defs = append(defs, col.definition())
	}
	defs = append(defs, fmt.Sprintf("PRIMARY KEY (%s)", primaryKey))
	if primaryKey != "id" {
		defs = append(defs, "UNIQUE KEY (id)")
	}
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n\t%s\n)", table, strings.Join(defs, ",\n\t"))
}

// insertRowQuery is the INSERT of row 1 with overrides on top, for the columns of cols. A column whose value is "" is
// left out.
func insertRowQuery(table string, cols []seedColumn, overrides map[string]string) string {
	names := make([]string, 0, len(cols))
	values := make([]string, 0, len(cols))
	for _, col := range cols {
		value := col.value
		if override, ok := overrides[col.name]; ok {
			value = override
		}
		if value == "" {
			continue
		}
		names = append(names, col.name)
		values = append(values, value)
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table, strings.Join(names, ", "), strings.Join(values, ", "))
}

// updateRowQuery is the update case's UPDATE of row 1: every column of cols that mysqlUpdateOverrides names, except the
// primary key, which the update must leave in place for the row to keep its identity, and includedcolumn, the column
// the schema evolution adds.
func updateRowQuery(table string, cols []seedColumn, primaryKey string) string {
	sets := make([]string, 0, len(cols)+1)
	for _, col := range cols {
		override, ok := mysqlUpdateOverrides[col.name]
		if !ok || col.name == primaryKey {
			continue
		}
		sets = append(sets, col.name+" = "+override.sql)
	}
	includedColumn := mysqlUpdateOverrides["includedcolumn"]
	sets = append(sets, "includedcolumn = "+includedColumn.sql)
	return fmt.Sprintf("UPDATE %s SET %s WHERE id = 1", table, strings.Join(sets, ", "))
}

// sourceConnString is the DSN of the database the suite's source config points at.
func sourceConnString(conf *testutils.TestConfig) string {
	config := conf.SourceBaseConfig
	// the mysql driver spells its single host "hosts"
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true",
		config.String("username"),
		config.String("password"),
		config.Host("hosts"),
		config.Int("port"),
		config.String("database"))
}

// ExecuteQuery runs operation on the source. A source-wide operation (the cases below, which
// include the DDL and deletion-vector suites' operations on their own fixed tables) runs once; any
// other operation is a table operation and runs on every table in conf.Tables, in key order,
// through ExecuteTableQuery.
func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	database := conf.SourceBaseConfig.String("database")
	connStr := sourceConnString(conf)
	db, err := sqlx.ConnectContext(ctx, "mysql", connStr)
	require.NoError(t, err, "failed to connect to  mysql")
	defer func() {
		require.NoError(t, db.Close())
	}()
	var query string

	switch operation {
	case "drop-all":
		_, err = db.ExecContext(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", database))
		require.NoError(t, err, "failed to drop database %s", database)
		query = fmt.Sprintf("CREATE DATABASE `%s`", database)

	case "setup_cdc":
		backfillStreams := performance.GetBackfillStreamsFromCDC(performanceCDCStreams)
		// truncate the cdc tables
		for idx, cdcStream := range performanceCDCStreams {
			_, err := db.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE %s", cdcStream))
			require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
			// mysql chunking strategy does not support 0 record sync
			_, err = db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s SELECT * FROM %s WHERE id > 15000000 LIMIT 1", cdcStream, backfillStreams[idx]))
			require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		}
		return

	case "reset_cdc_config":
		cdcSettings := map[string]string{
			"binlog_format":       "ROW",
			"binlog_row_image":    "FULL",
			"binlog_row_metadata": "FULL",
		}
		for variable, value := range cdcSettings {
			_, err := db.ExecContext(ctx, fmt.Sprintf("SET GLOBAL %s = '%s'", variable, value))
			require.NoError(t, err, fmt.Sprintf("failed to SET GLOBAL %s = %s", variable, value))
		}
		return

	case "bulk_cdc_data_insert":
		backfillStreams := performance.GetBackfillStreamsFromCDC(performanceCDCStreams)
		// insert the data into the cdc tables concurrently
		err := testutils.Concurrent(ctx, performanceCDCStreams, len(performanceCDCStreams), func(ctx context.Context, cdcStream string, executionNumber int) error {
			_, err := db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s SELECT * FROM %s LIMIT 15000000", cdcStream, backfillStreams[executionNumber]))
			return err
		})
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		return

	case "ddl-create", "ddl-drop":
		for _, table := range ddlTables {
			_, err = db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
			require.NoError(t, err, "failed to drop %s", table)
		}
		if operation == "ddl-drop" {
			return
		}
		for _, stmt := range []string{
			fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, a INT, b INT, status ENUM('new', 'paid'))", integration.DDLBacklogTable),
			fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, a INT, b INT, status ENUM('new', 'paid'))", integration.DDLSwapTable),
			"CREATE TABLE ddl_other (x INT)",
			"CREATE TABLE ddl_noise (id INT AUTO_INCREMENT PRIMARY KEY, v INT)",
		} {
			_, err = db.ExecContext(ctx, stmt)
			require.NoError(t, err, "failed to run %q", stmt)
		}
		return

	case "ddl-seed":
		for _, table := range []string{integration.DDLBacklogTable, integration.DDLSwapTable} {
			_, err = db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (100, 0, 0, 'new')", table))
			require.NoError(t, err, "failed to seed %s", table)
		}
		return

	case "ddl-noise-start":
		// Its own connection: db closes when this call returns, the writer outlives it.
		noise, err := sqlx.ConnectContext(ctx, "mysql", connStr)
		require.NoError(t, err, "failed to connect the noise writer")
		ddlNoise.stop, ddlNoise.done = make(chan struct{}), make(chan struct{})
		go func(stop, done chan struct{}) {
			defer close(done)
			defer noise.Close()
			for {
				select {
				case <-stop:
					return
				case <-time.After(5 * time.Millisecond):
					_, _ = noise.ExecContext(ctx, "INSERT INTO ddl_noise (v) VALUES (1)")
				}
			}
		}(ddlNoise.stop, ddlNoise.done)
		return

	case "ddl-noise-stop":
		if ddlNoise.stop != nil {
			close(ddlNoise.stop)
			<-ddlNoise.done
			ddlNoise.stop = nil
		}
		return

	case "ddl-backlog":
		// Rows between DDL, so each row decodes right only if every DDL before it, and none after
		// it, reached the saved column metadata. Each statement runs as written, so the binlog
		// gets the leading "--" comment too (the mysql client would strip it).
		backlog, swap := integration.DDLBacklogTable, integration.DDLSwapTable
		for _, stmt := range []string{
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (1, 10, 20, 'paid')", backlog),
			fmt.Sprintf("ALTER TABLE %s MODIFY a INT AFTER b", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (2, 11, 21, 'paid')", backlog),
			fmt.Sprintf("-- migration 42\nALTER TABLE %s MODIFY status ENUM('refunded', 'new', 'paid')", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (3, 12, 22, 'refunded')", backlog),
			fmt.Sprintf("ALTER TABLE %s ADD COLUMN note VARCHAR(20)", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status, note) VALUES (4, 13, 23, 'new', 'n4')", backlog),
			// DDL that must leave the backlog table's metadata alone.
			fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY)", backlog),
			fmt.Sprintf("CREATE TRIGGER ddl_backlog_trg BEFORE INSERT ON %s FOR EACH ROW SET NEW.b = NEW.b", backlog),
			"ALTER TABLE ddl_other ADD COLUMN y INT FIRST",
			"DROP TABLE IF EXISTS ddl_not_there",
			"CREATE TABLE ddl_geo (id INT PRIMARY KEY, g POINT NOT NULL)", // the parser cannot read POINT
			fmt.Sprintf("INSERT INTO %s (id, a, b, status, note) VALUES (5, 14, 24, 'paid', 'n5')", backlog),
			"DROP TRIGGER ddl_backlog_trg",
			fmt.Sprintf("ALTER TABLE %s MODIFY a INT AFTER id", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status, note) VALUES (6, 15, 25, 'refunded', 'n6')", backlog),

			// gh-ost: the shadow table gets the new layout, a row lands in the original during
			// the copy, then the names swap.
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (1, 10, 20, 'paid')", swap),
			fmt.Sprintf("CREATE TABLE _ddl_swap_gho LIKE %s", swap),
			"ALTER TABLE _ddl_swap_gho MODIFY a INT AFTER b",
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (2, 11, 21, 'paid')", swap),
			fmt.Sprintf("INSERT INTO _ddl_swap_gho (id, a, b, status) SELECT id, a, b, status FROM %s", swap),
			fmt.Sprintf("RENAME TABLE %s TO _ddl_swap_del, _ddl_swap_gho TO %s", swap, swap),
			"DROP TABLE _ddl_swap_del",
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (3, 12, 22, 'new')", swap),

			// A clause the parser cannot apply forgets ddl_swap's metadata, so ddl_backlog is the only
			// cached table when it is dropped and created again with a VARCHAR that names no charset.
			fmt.Sprintf("ALTER TABLE %s CONVERT TO CHARACTER SET DEFAULT", swap),
			fmt.Sprintf("DROP TABLE %s", backlog),
			fmt.Sprintf("CREATE TABLE %s (id INT PRIMARY KEY, b INT, a INT, status ENUM('refunded', 'new', 'paid'), note VARCHAR(20))", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status, note) VALUES (7, 16, 26, 'paid', 'n7')", backlog),
			fmt.Sprintf("ALTER TABLE %s MODIFY a INT AFTER id", backlog),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status, note) VALUES (8, 17, 27, 'new', 'n8')", backlog),
			// An app's startup CREATE with ddl_swap's layout before the cutover: MySQL logs it, though
			// ddl_swap exists and nothing changes.
			fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id INT PRIMARY KEY, a INT, b INT, status ENUM('new', 'paid'))", swap),
			fmt.Sprintf("INSERT INTO %s (id, a, b, status) VALUES (4, 13, 23, 'paid')", swap),
		} {
			_, err = db.ExecContext(ctx, stmt)
			require.NoError(t, err, "failed to run %q", stmt)
		}
		return

	case "dv-create":
		for _, table := range []string{integration.DVUnpartTable, integration.DVPartTable} {
			_, err = db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
			require.NoError(t, err, "failed to drop %s before create", table)
			_, err = db.ExecContext(ctx, fmt.Sprintf(`
				CREATE TABLE %s (
					id INT PRIMARY KEY,
					customer VARCHAR(64),
					amount DECIMAL(10,2),
					status VARCHAR(16),
					updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
				)`, table))
			require.NoError(t, err, "failed to create %s", table)
		}
		return

	case "dv-drop":
		for _, table := range []string{integration.DVUnpartTable, integration.DVPartTable} {
			_, err = db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
			require.NoError(t, err, "failed to drop %s", table)
		}
		return

	case "dv-seed":
		// id 2 and 3 share a status on purpose: whichever scenario deletes both is
		// relying on them landing in the same partition (and so the same data file)
		// on dv_part, while id 1, 4 and 5 spread across other partitions.
		rows := []struct {
			id     int
			status string
		}{
			{1, "new"}, {2, "processing"}, {3, "processing"}, {4, "shipped"}, {5, "shipped"},
		}
		for _, table := range []string{integration.DVUnpartTable, integration.DVPartTable} {
			for _, row := range rows {
				_, err = db.ExecContext(ctx, fmt.Sprintf(
					"INSERT INTO %s (id, customer, amount, status) VALUES (%d, 'customer_%d', %d.00, '%s')",
					table, row.id, row.id, row.id*100, row.status))
				require.NoError(t, err, "failed to seed %s row id=%d", table, row.id)
			}
		}
		return

	case "dv-unpart-update-id1":
		query = fmt.Sprintf("UPDATE %s SET amount = 150.00, status = 'updated' WHERE id = 1", integration.DVUnpartTable)

	case "dv-part-update-id1":
		// amount only, deliberately NOT status: status is dv_part's partition column, and a
		// partition-moving update is a separate, out-of-scope edge case (equality/positional
		// deletes get scoped to the row's new partition, not the old one it physically lives
		// in, orphaning the delete
		query = fmt.Sprintf("UPDATE %s SET amount = 150.00 WHERE id = 1", integration.DVPartTable)

	case "dv-unpart-delete-id5":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 5", integration.DVUnpartTable)

	case "dv-part-delete-id5":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 5", integration.DVPartTable)

	case "dv-unpart-delete-id2":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 2", integration.DVUnpartTable)

	case "dv-part-delete-id2":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 2", integration.DVPartTable)

	case "dv-unpart-delete-id3":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 3", integration.DVUnpartTable)

	case "dv-part-delete-id3":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 3", integration.DVPartTable)

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQuery(ctx, t, conf, tableKey, operation)
		}
		return
	}

	_, err = db.ExecContext(ctx, query)
	require.NoError(t, err, "Failed to execute %s operation", operation)
}

// ExecuteTableQuery runs a table operation on the one table keyed by tableKey, named with
// conf.TableName(tableKey).
// Columns named in conf.SeedExcludedColumns are left out of the seed DDL and DML entirely.
func ExecuteTableQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	excludedColumns := conf.SeedExcludedColumns
	seedCols := filterSeedColumns(t, excludedColumns)
	seedKey := seedPrimaryKey(conf, tableKey)

	connStr := sourceConnString(conf)
	db, err := sqlx.ConnectContext(ctx, "mysql", connStr)
	require.NoError(t, err, "failed to connect to  mysql")
	defer func() {
		require.NoError(t, db.Close())
	}()

	// integration test uses only one stream for testing
	integrationTestTable := conf.TableName(tableKey)
	var query string

	switch operation {
	case "create":
		query = createTableQuery(integrationTestTable, seedCols, seedKey)

	case "drop":
		query = fmt.Sprintf("DROP TABLE IF EXISTS %s", integrationTestTable)

	case "clean":
		query = fmt.Sprintf("DELETE FROM %s", integrationTestTable)

	case "add":
		insertTestData(ctx, t, db, integrationTestTable, excludedColumns, "'varchar_val'")

	case "insert":
		insertCDCRows(ctx, t, db, integrationTestTable, seedCols, "'varchar_val'")

	case "insert_2pc":
		query = insertRowQuery(integrationTestTable, seedCols,
			map[string]string{"id": "7", "id_cursor": "7", "id_cursor_binary": binaryCursor(7), "id_cursor_decimal": "7"})

	case "post_recovery":
		// the 2PC suite's sync after recovery reads what is already in the source

	// The partition suite's operations (see integration.PartitionAddOp): the standard rows and one seeded row per
	// partition column, the move of every seeded row to another partition, and the delete of the first seeded row.
	case integration.PartitionAddOp:
		insertTestData(ctx, t, db, integrationTestTable, excludedColumns, "'varchar_val'")
		insertPartitionRows(ctx, t, db, conf, tableKey, seedCols)

	case integration.PartitionUpdateOp, integration.PartitionCDCUpdateOp:
		movePartitionRows(ctx, t, db, conf, tableKey)

	case integration.PartitionDeleteOp:
		query = fmt.Sprintf("DELETE FROM %s WHERE %s = %d", integrationTestTable, mysqlRowKey, integration.PartitionSeedID)

	case "update", "cdc_update":
		query = updateRowQuery(integrationTestTable, seedCols, seedKey)

	case "delete":
		query = fmt.Sprintf("DELETE FROM %s WHERE id = 1", integrationTestTable)

	case "evolve-schema":
		// price_decimal widens its precision, which iceberg promotes in place, its identity partitions included
		query = fmt.Sprintf("ALTER TABLE %s MODIFY COLUMN id_int BIGINT, MODIFY COLUMN price_float DOUBLE, MODIFY COLUMN price_decimal DECIMAL(20,4), ADD COLUMN includedColumn INT;", integrationTestTable)

	default:
		t.Fatalf("Unsupported operation: %s", operation)
	}

	if query != "" {
		_, err = db.ExecContext(ctx, query)
		require.NoError(t, err, "Failed to execute %s operation", operation)
	}
	requireSourceEpochs(ctx, t, db, conf.Tables[tableKey], integrationTestTable, seedCols, operation)
}

// requireSourceEpochs checks that the rows the sync after operation expects hold, in every DATE, DATETIME and
// TIMESTAMP column, the value MySQL itself counts from 1970: a TIMESTAMP's instant (UNIX_TIMESTAMP) and a DATE's or
// DATETIME's wall clock, in micros. The verify then compares the destination with the same rows, so the two checks
// together hold the destination to MySQL's epoch. An operation whose sync expects no rows checks nothing.
func requireSourceEpochs(ctx context.Context, t *testing.T, db *sqlx.DB, spec *testutils.TableSpec, table string, seedCols []seedColumn, operation string) {
	t.Helper()
	if spec == nil {
		return
	}
	rows := spec.ExpectedRowsByOperation[testutils.Operation(operation)]
	if len(rows) == 0 {
		return
	}
	var columns, epochs []string
	for _, col := range seedCols {
		datatype := strings.ToUpper(col.datatype)
		switch {
		case strings.HasPrefix(datatype, "TIMESTAMP"):
			epochs = append(epochs, fmt.Sprintf("CAST(UNIX_TIMESTAMP(%s) * 1000000 AS SIGNED)", col.name))
		case strings.HasPrefix(datatype, "DATE"): // DATE and DATETIME
			epochs = append(epochs, fmt.Sprintf("TIMESTAMPDIFF(MICROSECOND, '1970-01-01', %s)", col.name))
		default:
			continue
		}
		columns = append(columns, col.name)
	}
	if len(columns) == 0 {
		return
	}
	// rows by key as KeyString spells it, since MySQL scans the key back as another integer type
	byKey := make(map[string]map[string]any, len(rows))
	keys := make([]string, 0, len(rows))
	for key, row := range rows {
		byKey[testutils.KeyString(key)] = row
		keys = append(keys, testutils.KeyString(key))
	}
	query := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s IN (%s)", spec.RowKey, strings.Join(epochs, ", "), table, spec.RowKey, strings.Join(keys, ", "))
	result, err := db.QueryContext(ctx, query)
	require.NoError(t, err, "failed to read the epochs of %s", table)
	defer result.Close()

	read := 0
	for result.Next() {
		values, err := sqlx.SliceScan(result)
		require.NoError(t, err, "failed to scan the epochs of %s", table)
		key := testutils.KeyString(scannedInt(t, values[0]))
		expected, found := byKey[key]
		require.Truef(t, found, "%s returned row %s, which the sync after %s does not expect", table, key, operation)
		want, got := map[string]any{}, map[string]any{}
		for i, column := range columns {
			value, named := expected[column]
			if !named {
				continue // a column the row leaves unchecked
			}
			switch v := value.(type) {
			case nil:
				want[column] = nil
			case arrow.Timestamp:
				want[column] = int64(v)
			case arrow.Date32:
				want[column] = int64(v) * 24 * int64(time.Hour/time.Microsecond)
			default:
				t.Fatalf("row %s expects %s as %T, which is not a date or timestamp", key, column, value)
			}
			got[column] = scannedInt(t, values[i+1])
		}
		require.Equalf(t, want, got, "row %s of %s: MySQL's epoch (got) differs from the expected row (want)", key, table)
		read++
	}
	require.NoError(t, result.Err(), "failed to read the epochs of %s", table)
	require.Equalf(t, len(rows), read, "%s holds %d of the %d rows the sync after %s expects", table, read, len(rows), operation)
}

// scannedInt is a scanned integer as an int64, nil for NULL. The driver hands an integer back as int64, or as its text.
func scannedInt(t *testing.T, value any) any {
	t.Helper()
	switch v := value.(type) {
	case nil:
		return nil
	case int64:
		return v
	case []byte:
		n, err := strconv.ParseInt(string(v), 10, 64)
		require.NoError(t, err, "%q is not an integer", v)
		return n
	default:
		t.Fatalf("scanned %T, not an integer", value)
		return nil
	}
}

// insertCDCRows inserts the row the CDC insert case syncs, with varcharValue in name_varchar, and a row the filter drops.
func insertCDCRows(ctx context.Context, t *testing.T, db *sqlx.DB, tableName string, seedCols []seedColumn, varcharValue string) {
	t.Helper()
	overrides := map[string]string{"id": "6", "id_cursor": "6", "id_cursor_binary": binaryCursor(6), "id_cursor_decimal": "6", "excludedColumn": "101", "name_varchar": varcharValue}
	query := insertRowQuery(tableName, seedCols, overrides)
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "Failed to execute insert operation")
	// insert a filtered doc; its id_cursor_binary and id_cursor_decimal top every other row's, so a binary
	// or decimal cursor incremental sync reads it and only the filter decides whether it reaches the destination
	filteredRow, _ := mysqlOverriddenRow(mysqlFilteredOverrides)
	filteredOverrides := map[string]string{"id": "999", "id_cursor_binary": "X'FFFF'", "id_cursor_decimal": "9999999999999999.9999"}
	maps.Copy(filteredRow, filteredOverrides)
	filteredQuery := insertRowQuery(tableName, seedCols, filteredRow)
	_, err = db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// insertTestData inserts test data into the specified table
func insertTestData(ctx context.Context, t *testing.T, db *sqlx.DB, tableName string, excludedColumns []string, varcharValue string) {
	t.Helper()

	seedCols := filterSeedColumns(t, excludedColumns)
	for i := 1; i <= 5; i++ {
		row := mysqlStandardRow(i, varcharValue)
		query := insertRowQuery(tableName, seedCols, row)
		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, "Failed to insert test data row %d", i)
	}
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredRow, _ := mysqlOverriddenRow(mysqlFilteredOverrides)
	filteredOverrides := map[string]string{
		"id":                     "998",
		"price_decimal":          "500234.123",
		"amount_decimal_9_2":     "500234.12",
		"price_double":           "500234.123",
		"price_double_precision": "500234.123",
		"price_float":            "500234.0",
		"price_numeric":          "500234.123",
		"price_real":             "500234.123",
		"created_date":           "'2021-06-15 10:00:00'",
	}
	maps.Copy(filteredRow, filteredOverrides)
	filteredQuery := insertRowQuery(tableName, seedCols, filteredRow)
	_, err := db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// mysqlStandardRow is the overrides of standard row i on the seed list: its id and cursors, the excluded column and
// varcharValue in name_varchar. Every other column keeps its value in seedColumns, which ExpectedMySQLData holds.
func mysqlStandardRow(i int, varcharValue string) map[string]string {
	return map[string]string{
		"id": strconv.Itoa(i), "id_cursor": strconv.Itoa(i), "id_cursor_binary": binaryCursor(i),
		"id_cursor_decimal": strconv.Itoa(i), "excludedColumn": "100", "name_varchar": varcharValue,
	}
}

// mysqlOverride is one column of a row that differs from standard row 1, on both sides: the SQL literal the source is
// given and the value the destination returns for it. A nil expected value leaves the column unchecked; mysqlNull
// expects the destination to hold NULL.
type mysqlOverride struct {
	sql      string
	expected any
}

// mysqlNullValue is the type of mysqlNull, the expected value of an override whose column the destination must hold as
// NULL. mysqlOverriddenRow recognizes it by its type.
type mysqlNullValue struct{}

var mysqlNull = mysqlNullValue{}

// mysqlOverriddenRow is standard row 1 with overrides on top, on both sides: the source overrides for insertRowQuery
// and the expected row (ExpectedMySQLData). A row that differs from row 1 names only the columns it changes.
// overrides is only read.
func mysqlOverriddenRow(overrides map[string]mysqlOverride) (source map[string]string, expected map[string]any) {
	source = mysqlStandardRow(1, "'varchar_val'")
	expected = maps.Clone(ExpectedMySQLData)
	for column, override := range overrides {
		source[column] = override.sql
		if override.expected == nil {
			delete(expected, column)
			continue
		}
		if _, isNull := override.expected.(mysqlNullValue); isNull {
			expected[column] = nil
			continue
		}
		expected[column] = override.expected
	}
	return source, expected
}

// mysqlFilteredOverrides are the columns the row the filter drops (998, and 999 of the insert step) overrides on row 1:
// its cursors and excluded column, the values a filter of the MySQL suites reads, and NULL in every column the
// filtered row leaves empty. The price and created_date columns are not checked: 998 overrides them again
// (insertTestData), so the two rows disagree there; nor is any column the filtered row leaves NULL. Row 1's latin1
// and grade values are the filtered row's too, so they are not named here.
var mysqlFilteredOverrides = map[string]mysqlOverride{
	"id_bigint":                     {sql: "111111111111111", expected: int64(111111111111111)},
	"id_int":                        {sql: "0", expected: int32(0)},
	"id_cursor":                     {sql: "-1"},
	"id_cursor_binary":              {sql: "X'00'"},
	"id_cursor_decimal":             {sql: "-1"},
	"id_int_unsigned":               {sql: "0", expected: int64(0)},
	"id_integer":                    {sql: "0", expected: int32(0)},
	"id_integer_unsigned":           {sql: "0", expected: int64(0)},
	"id_mediumint":                  {sql: "0", expected: int32(0)},
	"id_mediumint_unsigned":         {sql: "0", expected: int32(0)},
	"id_smallint":                   {sql: "0", expected: int32(0)},
	"id_smallint_unsigned":          {sql: "0", expected: int32(0)},
	"id_tinyint":                    {sql: "0", expected: int32(0)},
	"id_tinyint_unsigned":           {sql: "0", expected: int32(0)},
	"id_tinyint_unsigned_max":       {sql: "0", expected: int32(0)},
	"id_smallint_unsigned_max":      {sql: "0", expected: int32(0)},
	"id_mediumint_unsigned_max":     {sql: "0", expected: int32(0)},
	"id_mediumint_unsigned_signbit": {sql: "0", expected: int32(0)},
	"id_int_unsigned_max":           {sql: "0", expected: int64(0)},
	"price_decimal":                 {sql: "50.123"},
	"amount_decimal_9_2":            {sql: "50.12"},
	"amount_decimal_unsigned":       {sql: "0", expected: testutils.Decimal("0.00")},
	"amount_decimal_20_15":          {sql: "0", expected: testutils.Decimal("0.000000000000000")},
	"amount_decimal_38_30":          {sql: "0", expected: testutils.Decimal("0.000000000000000000000000000000")},
	"amount_decimal_39_0":           {sql: "0", expected: float64(0)},
	"amount_decimal_65_30":          {sql: "0", expected: float64(0)},
	"price_double":                  {sql: "50.123"},
	"price_double_precision":        {sql: "50.123"},
	"price_float":                   {sql: "50.0"},
	"price_numeric":                 {sql: "50.123"},
	"price_real":                    {sql: "50.123"},
	"name_char":                     {sql: "'x'", expected: "x"},
	"name_varchar":                  {sql: "'filtered_val'", expected: "filtered_val"},
	"name_text":                     {sql: "'filtered text'", expected: "filtered text"},
	"name_tinytext":                 {sql: "'filtered tiny'", expected: "filtered tiny"},
	"name_mediumtext":               {sql: "'filtered medium'", expected: "filtered medium"},
	"name_longtext":                 {sql: "'filtered long'", expected: "filtered long"},
	"created_date":                  {sql: "'2022-06-15 10:00:00'"},
	"created_timestamp":             {sql: "'2021-06-15 10:00:00'", expected: arrow.Timestamp(time.Date(2021, 6, 15, 4, 30, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond))},
	"is_active":                     {sql: "0", expected: int32(0)},
	"long_varchar":                  {sql: "'filtered long varchar'", expected: "filtered long varchar"},
	"name_bool":                     {sql: "0", expected: int32(0)},
	"status":                        {sql: "'inactive'", expected: "inactive"},
	"priority":                      {sql: "'low'", expected: "low"},
	"name_ucs2":                     {sql: "'filtered ucs2'", expected: "filtered ucs2"},
	"name_utf16le":                  {sql: "'filtered utf16le'", expected: "filtered utf16le"},
	"name_latin1":                   {sql: "'filtered latin1'", expected: "filtered latin1"},
	"permissions":                   {sql: "'execute'", expected: "execute"},
	"id_bigint_unsigned":            {sql: "0", expected: int64(0)},
	"id_bigint_unsigned_signbit":    {sql: "0", expected: int64(0)},
	"id_bigint_unsigned_max":        {sql: "0", expected: int64(0)},
	"tags":                          {sql: "'music'", expected: "music"},
	"data_fixed_binary":             {sql: "X'00'", expected: make([]byte, 16)}, // X'00', which MySQL pads to BINARY(16)
	"data_varbinary":                {sql: "X'01'", expected: []byte{0x01}},
	"data_blob":                     {sql: "X'00'", expected: []byte{0x00}},
	"data_fixed_binary_utf8":        {sql: "X'66696C7431323334'", expected: []byte("filt1234")},
	"id_tinyint_edge":               {sql: "NULL"},
	"id_smallint_edge":              {sql: "NULL"},
	"id_mediumint_edge":             {sql: "NULL"},
	"id_int_edge":                   {sql: "NULL"},
	"id_bigint_edge":                {sql: "NULL"},
	"col_year":                      {sql: "NULL"},
	"col_date_edge":                 {sql: "NULL"},
	"col_datetime_edge":             {sql: "NULL"},
	"col_timestamp_edge":            {sql: "NULL"},
	"price_double_max":              {sql: "NULL"},
	"price_double_tiny":             {sql: "NULL"},
	"price_double_negzero":          {sql: "NULL"},
	"price_float_max":               {sql: "NULL"},
	"col_decimal_neg":               {sql: "NULL"},
	"name_text_special":             {sql: "NULL"},
	"name_text_empty":               {sql: "NULL"},
	"name_longtext_big":             {sql: "NULL"},
	"col_null_to_val":               {sql: "NULL"},
	"col_val_to_null":               {sql: "NULL"},
	"col_null_stay":                 {sql: "NULL"},
	"col_null_tinyint":              {sql: "NULL"},
	"col_null_decimal":              {sql: "NULL"},
	"col_null_double":               {sql: "NULL"},
	"col_null_text":                 {sql: "NULL"},
	"col_null_varchar":              {sql: "NULL"},
	"col_null_date":                 {sql: "NULL"},
	"col_null_datetime":             {sql: "NULL"},
	"col_null_timestamp":            {sql: "NULL"},
	"col_null_enum":                 {sql: "NULL"},
	"col_null_blob":                 {sql: "NULL"},
	"col_val_to_null_text":          {sql: "NULL"},
	"col_val_to_null_datetime":      {sql: "NULL"},
	"col_val_to_null_decimal":       {sql: "NULL"},
	"col_bit":                       {sql: "NULL"},
	"col_point":                     {sql: "NULL"},
	"col_time":                      {sql: "NULL"},
	"col_tinyblob":                  {sql: "NULL"},
	"col_mediumblob":                {sql: "NULL"},
	"col_longblob":                  {sql: "NULL"},
	"col_geometry":                  {sql: "NULL"},
	"col_linestring":                {sql: "NULL"},
	"col_polygon":                   {sql: "NULL"},
	"col_multipoint":                {sql: "NULL"},
	"col_multilinestring":           {sql: "NULL"},
	"col_multipolygon":              {sql: "NULL"},
	"col_geomcollection":            {sql: "NULL"},
	"excludedColumn":                {sql: "200"},
}

// mysqlUpdateOverrides are the columns the update case rewrites on row 1 (updateRowQuery), with the value the
// destination returns for each. The schema evolution before it widens id_int and price_float and adds
// includedcolumn, so those expect the wider types. The cursors and the excluded column are not checked.
// TODO: olake has no uint64 data type, so the id_bigint_unsigned_* values past MaxInt64 pin what olake writes today,
// not what MySQL stored.
var mysqlUpdateOverrides = map[string]mysqlOverride{
	"id_bigint":                     {sql: "987654321098765", expected: int64(987654321098765)},
	"id_int":                        {sql: "200", expected: int64(200)},
	"id_cursor":                     {sql: "NULL"},
	"id_cursor_binary":              {sql: "NULL"},
	"id_cursor_decimal":             {sql: "NULL"},
	"id_int_unsigned":               {sql: "4294967293", expected: int64(4294967293)},
	"id_integer":                    {sql: "202", expected: int32(202)},
	"id_integer_unsigned":           {sql: "4294967292", expected: int64(4294967292)},
	"id_mediumint":                  {sql: "6001", expected: int32(6001)},
	"id_mediumint_unsigned":         {sql: "6002", expected: int32(6002)},
	"id_smallint":                   {sql: "201", expected: int32(201)},
	"id_smallint_unsigned":          {sql: "202", expected: int32(202)},
	"id_tinyint":                    {sql: "60", expected: int32(60)},
	"id_tinyint_unsigned":           {sql: "61", expected: int32(61)},
	"id_tinyint_unsigned_max":       {sql: "254", expected: int32(254)},
	"id_smallint_unsigned_max":      {sql: "65534", expected: int32(65534)},
	"id_mediumint_unsigned_max":     {sql: "16777214", expected: int32(16777214)},
	"id_mediumint_unsigned_signbit": {sql: "8388609", expected: int32(8388609)},
	"id_int_unsigned_max":           {sql: "4294967294", expected: int64(4294967294)},
	"price_decimal":                 {sql: "12345678901234.5678", expected: testutils.Decimal("12345678901234.5678")},
	"amount_decimal_9_2":            {sql: "1234567.89", expected: testutils.Decimal("1234567.89")},
	"amount_decimal_unsigned":       {sql: "12345678.90", expected: testutils.Decimal("12345678.90")},
	"amount_decimal_20_15":          {sql: "54321.543210987654321", expected: testutils.Decimal("54321.543210987654321")},
	"amount_decimal_38_30":          {sql: "87654321.098765432109876543210987654321", expected: testutils.Decimal("87654321.098765432109876543210987654321")},
	"amount_decimal_39_0":           {sql: "987654321098765432109876543210987654321", expected: float64(987654321098765432109876543210987654321)},
	"amount_decimal_65_30":          {sql: "98765432109876543210987654321098765.098765432109876543210987654321", expected: float64(98765432109876543210987654321098765.098765432109876543210987654321)},
	"price_double":                  {sql: "654.321", expected: float64(654.321)},
	"price_double_precision":        {sql: "654.321", expected: float64(654.321)},
	"price_float":                   {sql: "543.21", expected: float64(543.21)},
	"price_numeric":                 {sql: "543.21", expected: testutils.Decimal("543.21")},
	"price_real":                    {sql: "654.321", expected: float64(654.321)},
	"name_char":                     {sql: "'X'", expected: "X"},
	"name_varchar":                  {sql: "'updated varchar'", expected: "updated varchar"},
	"name_text":                     {sql: "'updated text'", expected: "updated text"},
	"name_tinytext":                 {sql: "'upd tiny'", expected: "upd tiny"},
	"name_mediumtext":               {sql: "'upd medium'", expected: "upd medium"},
	"name_longtext":                 {sql: "'upd long'", expected: "upd long"},
	"created_date":                  {sql: "'2024-07-01 15:30:00.573605'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"created_timestamp":             {sql: "'2024-07-01 15:30:00.573605'", expected: arrow.Timestamp(time.Date(2024, 7, 1, 10, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond))},
	"is_active":                     {sql: "0", expected: int32(0)},
	"long_varchar":                  {sql: "'updated long...'", expected: "updated long..."},
	"name_bool":                     {sql: "0", expected: int32(0)},
	"status":                        {sql: "'pending'", expected: "pending"},
	"priority":                      {sql: "'low'", expected: "low"},
	"name_ucs2":                     {sql: "'updated ucs2'", expected: "updated ucs2"},
	"name_utf16le":                  {sql: "'updated utf16le'", expected: "updated utf16le"},
	"name_latin1_cp1252":            {sql: "'" + latin1Cp1252UpdatedValue + "'", expected: latin1Cp1252UpdatedValue},
	"text_latin1_cp1252":            {sql: "'" + latin1Cp1252UpdatedValue + "'", expected: latin1Cp1252UpdatedValue},
	"grade":                         {sql: "'café'", expected: "café"},
	"name_latin1":                   {sql: "'updated latin1'", expected: "updated latin1"},
	"permissions":                   {sql: "'read,write,execute'", expected: "read,write,execute"},
	"id_bigint_unsigned":            {sql: "6003", expected: int64(6003)},
	"id_bigint_unsigned_signbit":    {sql: "9223372036854775809", expected: int64(math.MinInt64 + 1)}, // should be 9223372036854775809 (2^63+1)
	"id_bigint_unsigned_max":        {sql: "18446744073709551614", expected: int64(-2)},               // should be 18446744073709551614 (2^64-2)
	"tags":                          {sql: "'gaming,reading'", expected: "gaming,reading"},
	"data_fixed_binary":             {sql: "X'FFFE'", expected: []byte{0xff, 0xfe, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}}, // MySQL pads BINARY(16)
	"data_varbinary":                {sql: "X'0102FF0000'", expected: []byte{0x01, 0x02, 0xff, 0x00, 0x00}},
	"data_blob":                     {sql: "X'E28228'", expected: []byte{0xe2, 0x82, 0x28}},
	"data_fixed_binary_utf8":        {sql: "X'7570646174653132'", expected: []byte("update12")},
	"id_tinyint_edge":               {sql: "127", expected: int32(127)},
	"id_smallint_edge":              {sql: "32767", expected: int32(32767)},
	"id_mediumint_edge":             {sql: "8388607", expected: int32(8388607)},
	"id_int_edge":                   {sql: "2147483647", expected: int32(2147483647)},
	"id_bigint_edge":                {sql: "9223372036854775807", expected: int64(9223372036854775807)},
	"col_year":                      {sql: "2155", expected: int64(2155)},
	"col_date_edge":                 {sql: `'9999-12-31'`, expected: arrow.Date32FromTime(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC))},
	"col_datetime_edge":             {sql: `'9999-12-31 23:59:59.999999'`, expected: arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro())},
	"col_timestamp_edge":            {sql: `'2038-01-19 03:14:07.999999'`, expected: arrow.Timestamp(time.Date(2038, 1, 18, 21, 44, 7, 999999000, time.UTC).UnixMicro())},
	"price_double_max":              {sql: "-1.7976931348623157e308", expected: float64(-1.7976931348623157e308)},
	"price_double_tiny":             {sql: "-2.2250738585072014e-308", expected: float64(-2.2250738585072014e-308)},
	"price_double_negzero":          {sql: "0", expected: float64(0)},
	"price_float_max":               {sql: "-3.4e38", expected: float32(-3.4e38)},
	"col_decimal_neg":               {sql: "0.0001", expected: testutils.Decimal("0.0001")},
	"name_text_special":             {sql: `''`, expected: ""},
	"name_text_empty":               {sql: "NULL", expected: mysqlNull},
	"name_longtext_big":             {sql: `'short'`, expected: "short"},
	"col_null_to_val":               {sql: "5", expected: int32(5)},
	"col_val_to_null":               {sql: "NULL", expected: mysqlNull},
	"col_null_stay":                 {sql: "NULL", expected: mysqlNull},
	"col_null_tinyint":              {sql: "127", expected: int32(127)},
	"col_null_decimal":              {sql: "-1.5", expected: testutils.Decimal("-1.5000")},
	"col_null_double":               {sql: "1.5", expected: float64(1.5)},
	"col_null_text":                 {sql: `''`, expected: ""},
	"col_null_varchar":              {sql: `'x'`, expected: "x"},
	"col_null_date":                 {sql: `'2024-01-01'`, expected: arrow.Date32FromTime(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))},
	"col_null_datetime":             {sql: `'2024-01-01 00:00:00'`, expected: arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_timestamp":            {sql: `'2024-01-01 00:00:00'`, expected: arrow.Timestamp(time.Date(2023, 12, 31, 18, 30, 0, 0, time.UTC).UnixMicro())},
	"col_null_enum":                 {sql: `'a'`, expected: "a"},
	"col_null_blob":                 {sql: `X'00'`, expected: []byte{0x00}},
	"col_val_to_null_text":          {sql: "NULL", expected: mysqlNull},
	"col_val_to_null_datetime":      {sql: "NULL", expected: mysqlNull},
	"col_val_to_null_decimal":       {sql: "NULL", expected: mysqlNull},
	"col_bit":                       {sql: "b'01010101'", expected: int32(85)},
	"col_point":                     {sql: "ST_GeomFromText('POINT(3 4)')", expected: "POINT(3 4)"},
	"col_time":                      {sql: `'23:59:59.654321'`, expected: "23:59:59.654321"},
	"col_datetime_fsp0":             {sql: `'2024-07-01 15:30:01'`, expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 1, 0, time.UTC).UnixMicro())},
	"col_datetime_fsp3":             {sql: `'2024-07-01 15:30:00.123'`, expected: arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 123000000, time.UTC).UnixMicro())},
	"col_timestamp_fsp0":            {sql: `'2024-07-01 15:30:01'`, expected: arrow.Timestamp(time.Date(2024, 7, 1, 10, 0, 1, 0, time.UTC).UnixMicro())},
	"col_timestamp_fsp3":            {sql: `'2024-07-01 15:30:00.123'`, expected: arrow.Timestamp(time.Date(2024, 7, 1, 10, 0, 0, 123000000, time.UTC).UnixMicro())},
	"col_time_fsp0":                 {sql: `'23:59:59'`, expected: "23:59:59"},
	"col_tinyblob":                  {sql: `X'FE02'`, expected: []byte{0xfe, 0x02}},
	"col_mediumblob":                {sql: `X'0A0B0C'`, expected: []byte{0x0a, 0x0b, 0x0c}},
	"col_longblob":                  {sql: `X'00'`, expected: []byte{0x00}},
	"col_geometry":                  {sql: `ST_GeomFromText('LINESTRING(0 0,1 1)')`, expected: "LINESTRING(0 0,1 1)"},
	"col_linestring":                {sql: `ST_GeomFromText('LINESTRING(2 2,3 3,4 4)')`, expected: "LINESTRING(2 2,3 3,4 4)"},
	"col_polygon":                   {sql: `ST_GeomFromText('POLYGON((0 0,2 0,2 2,0 2,0 0))')`, expected: "POLYGON((0 0,2 0,2 2,0 2,0 0))"},
	"col_multipoint":                {sql: `ST_GeomFromText('MULTIPOINT(2 2,3 3)')`, expected: "MULTIPOINT((2 2),(3 3))"},
	"col_multilinestring":           {sql: `ST_GeomFromText('MULTILINESTRING((4 4,5 5))')`, expected: "MULTILINESTRING((4 4,5 5))"},
	"col_multipolygon":              {sql: `ST_GeomFromText('MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)))')`, expected: "MULTIPOLYGON(((0 0,2 0,2 2,0 2,0 0)))"},
	"col_geomcollection":            {sql: `ST_GeomFromText('GEOMETRYCOLLECTION(POINT(2 2))')`, expected: "GEOMETRYCOLLECTION(POINT(2 2))"},
	"excludedColumn":                {sql: "102"},
	"includedcolumn":                {sql: "202", expected: int32(202)},
}

// insertPartitionRows inserts the seeded rows of the table keyed by tableKey (mysqlPartitionOverrides in
// mysql_partition_test.go): row 1 under the seeded id, with the row's overrides on top.
func insertPartitionRows(ctx context.Context, t *testing.T, db *sqlx.DB, conf *testutils.TestConfig, tableKey string, seedCols []seedColumn) {
	t.Helper()
	tableName := conf.TableName(tableKey)
	rows := mysqlPartitionOverrides(t, conf.Tables[tableKey].StreamSettings)
	for i, overrides := range rows {
		source, _ := mysqlOverriddenRow(overrides)
		source[mysqlRowKey] = strconv.Itoa(integration.PartitionSeedID + i)
		query := insertRowQuery(tableName, seedCols, source)
		_, err := db.ExecContext(ctx, query)
		require.NoErrorf(t, err, "failed to seed partition row %d into %s", i, tableName)
	}
	t.Logf("Seeded %d partition rows into %s", len(rows), tableName)
}

// movePartitionRows moves every seeded row of the table keyed by tableKey to the next seeded row's partitions
// (mysqlPartitionMoveTarget): every partition column takes the target row's value, which is row 1's when the target
// row does not override it (NULL when row 1 holds none). The moved row gets a cursor above every earlier one, so the
// incremental sync reads it.
func movePartitionRows(ctx context.Context, t *testing.T, db *sqlx.DB, conf *testutils.TestConfig, tableKey string) {
	t.Helper()
	tableName := conf.TableName(tableKey)
	settings := conf.Tables[tableKey].StreamSettings
	rows := mysqlPartitionOverrides(t, settings)
	columns := integration.PartitionSeedColumns(settings)
	seedCols := filterSeedColumns(t, conf.SeedExcludedColumns)
	rowOne := make(map[string]string, len(seedCols))
	for _, col := range seedCols {
		rowOne[col.name] = col.value
	}
	for i := range rows {
		targetOverrides := mysqlPartitionMoveTarget(rows, i)
		target, _ := mysqlOverriddenRow(targetOverrides)
		assignments := []string{fmt.Sprintf("id_cursor = %d", integration.PartitionMovedCursor+i)}
		for _, column := range columns {
			value, ok := target[column]
			if !ok {
				value = rowOne[column]
			}
			if value == "" {
				value = "NULL"
			}
			assignments = append(assignments, column+" = "+value)
		}
		query := fmt.Sprintf("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), mysqlRowKey, integration.PartitionSeedID+i)
		_, err := db.ExecContext(ctx, query)
		require.NoErrorf(t, err, "failed to move partition row %d of %s", i, tableName)
	}
	t.Logf("Moved %d partition rows of %s to the next row's partitions", len(rows), tableName)
}

// latin1Cp1252Value is what the INSERTs write to the latin1 cp1252 columns: all 27 characters
// MySQL's latin1 (cp1252) defines in 0x80-0x9F, the range where cp1252 and ISO-8859-1 differ,
// then ® and é from the range they share. Decoding binlog latin1 as ISO-8859-1 turns the 27
// into C1 control characters, so the CDC cases catch it; the TEXT column covers the []byte path.
const latin1Cp1252Value = "€‚ƒ„…†‡ˆ‰Š‹ŒŽ‘’“”•–—˜™š›œžŸ ® é"

// latin1Cp1252UpdatedValue is what the UPDATE writes to the same columns.
const latin1Cp1252UpdatedValue = "updated Ÿ Œ œ ’ ™ €"

// The id_int_unsigned / id_integer_unsigned values are deliberately ABOVE int32 range (max
// INT UNSIGNED is 4294967295). That is what makes state version 4 observable: at v>=4 the driver
// reinterprets the raw bits as uint32 and the value survives as int64, while at v<=3 it strips the
// "unsigned " prefix, maps to Int32, and the same bits read back as -1 / -2 -- the overflow
// constants/state_version.go's version 4 note describes. Keep them above 2^31-1; small values
// make the gate invisible because they fit in both types.
// TODO: olake has no uint64 data type, so the id_bigint_unsigned_* values past MaxInt64 pin what
// olake writes today, not what MySQL stored.
// mysqlRowKey is the column the expected rows are keyed by: the id every row is inserted with.
const mysqlRowKey = "id"

// setMySQLExpectedRows sets the rows each step of the sync suites writes: the backfill writes the seed rows 1..5,
// "insert" adds row 6, and "update" rewrites row 1.
func setMySQLExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mysqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5)),
		"insert":     testutils.RowsOf(ExpectedMySQLData, []any{6}),
		"update":     testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
	}
}

// setMySQL2PCExpectedRows sets the rows each step of the 2PC suite writes (tests/testutils/integration/2pc.go): the
// backfill writes the seed rows 1..5, "insert" adds row 6, and "insert_2pc" adds row 7, which the sync after
// recovery writes. The recovery sync itself writes no new row. The 2PC suite runs no update.
func setMySQL2PCExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mysqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":           testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5)),
		"insert":        testutils.RowsOf(ExpectedMySQLData, []any{6}),
		"post_recovery": testutils.RowsOf(ExpectedMySQLData, []any{7}),
	}
}

// setMySQLFilteredExpectedRows sets the rows each step of a sync suite writes when its filter keeps only the
// filtered rows (the binary and decimal suites' filter_inclusive cases): the backfill writes the filtered seed row
// 998, "insert" adds the filtered row 999, and "update" rewrites row 1, whose new value the filter keeps too.
func setMySQLFilteredExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mysqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":        testutils.RowsOf(ExpectedFilteredData, []any{998}),
		"insert":     testutils.RowsOf(ExpectedFilteredData, []any{999}),
		"update":     testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedData(), []any{1}),
	}
}

// setMySQLBinaryKeyExpectedRows sets the rows of the binary suite's partition case, which keys the table on
// id_cursor_binary: the rows of setMySQLExpectedRows, where the updated row 1 also carries the _olake_id its binary
// cursor hashes to.
func setMySQLBinaryKeyExpectedRows(spec *testutils.TableSpec) {
	spec.RowKey = mysqlRowKey
	spec.ExpectedRowsByOperation = map[testutils.Operation]testutils.ExpectedRows{
		"add":    testutils.RowsOf(ExpectedMySQLData, testutils.Keys(1, 5)),
		"insert": testutils.RowsOf(ExpectedMySQLData, []any{6}),
		"update": testutils.RowsOf(ExpectedUpdatedData(), []any{1}, func(key any, row map[string]any) {
			row["_olake_id"] = binaryCursorOlakeID(key.(int))
		}),
		"cdc_update": testutils.RowsOf(ExpectedUpdatedData(), []any{1}, func(key any, row map[string]any) {
			row["_olake_id"] = binaryCursorOlakeID(key.(int))
		}),
	}
}

// ExpectedMySQLData is the base row: what every seed row and inserted row holds. The test server runs in IST (TZ in
// drivers/mysql/docker-compose.yml) and the seeding sessions keep its zone, so MySQL reads a TIMESTAMP literal as IST:
// an expected TIMESTAMP, here and in every override, is that instant in UTC, 5h30 before the literal.
var ExpectedMySQLData = map[string]interface{}{
	"id_bigint":             int64(123456789012345),
	"id_int":                int32(100),
	"id_int_unsigned":       int64(4294967295),
	"id_integer":            int32(102),
	"id_integer_unsigned":   int64(4294967294),
	"id_mediumint":          int32(5001),
	"id_mediumint_unsigned": int32(5002),
	"id_smallint":           int32(101),
	"id_smallint_unsigned":  int32(102),
	"id_tinyint":            int32(50),
	"id_tinyint_unsigned":   int32(51),
	// unsigned maxima: the binlog reports these as negative signed ints (255 -> int8(-1)), so they
	// only survive if the driver masks the sign extension back off. mediumint is the odd one out:
	// it is 3 bytes wide inside a 4-byte int32, so everything from 8388608 up is sign-extended too
	"id_tinyint_unsigned_max":       int32(255),
	"id_smallint_unsigned_max":      int32(65535),
	"id_mediumint_unsigned_max":     int32(16777215),
	"id_mediumint_unsigned_signbit": int32(8388608),
	"id_int_unsigned_max":           int64(4294967295),
	"id_bigint_unsigned":            int64(5003),
	"id_bigint_unsigned_signbit":    int64(math.MinInt64), // should be 9223372036854775808 (2^63)
	"id_bigint_unsigned_max":        int64(-1),            // should be 18446744073709551615 (2^64-1)
	"price_decimal":                 testutils.Decimal("123.4500"),
	"amount_decimal_9_2":            testutils.Decimal("5330197.27"),
	"amount_decimal_unsigned":       testutils.Decimal("99999999.99"),
	"amount_decimal_20_15":          testutils.Decimal("12345.123456789012345"),
	"amount_decimal_38_30":          testutils.Decimal("12345678.123456789012345678901234567890"),
	"amount_decimal_39_0":           float64(123456789012345678901234567890123456789),
	"amount_decimal_65_30":          float64(12345678901234567890123456789012345.123456789012345678901234567890),
	"price_double":                  float64(123.456),
	"price_double_precision":        float64(123.456),
	"price_float":                   float32(123.45),
	"price_numeric":                 testutils.Decimal("123.45"),
	"price_real":                    float64(123.456),
	"name_char":                     "c",
	"name_varchar":                  "varchar_val",
	"name_text":                     "text_val",
	"name_tinytext":                 "tinytext_val",
	"name_mediumtext":               "mediumtext_val",
	"name_longtext":                 "longtext_val",
	"created_date":                  arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"created_timestamp":             arrow.Timestamp(time.Date(2023, 1, 1, 6, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"is_active":                     int32(1),
	"long_varchar":                  "long_varchar_val",
	"name_bool":                     int32(1),
	"status":                        "active",
	"priority":                      "high",
	"name_latin1":                   "latin1_val",
	"name_ucs2":                     "ucs2_val",
	"name_utf16le":                  "utf16le_val",
	"name_latin1_cp1252":            latin1Cp1252Value,
	"text_latin1_cp1252":            latin1Cp1252Value,
	"grade":                         "naïve",
	"tags":                          "sports,reading",
	"permissions":                   "read,write",
	"data_fixed_binary":             []byte{0x12, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14, 0x17, 0x40, 0x00},
	"data_fixed_binary_utf8":        []byte("olake123"),
	"data_varbinary":                []byte{0x00, 0xff, 0x10, 0xfe},
	"data_blob":                     []byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a},
	"id_tinyint_edge":               int32(-128),
	"id_smallint_edge":              int32(-32768),
	"id_mediumint_edge":             int32(-8388608),
	"id_int_edge":                   int32(-2147483648),
	"id_bigint_edge":                int64(-9223372036854775808),
	"col_year":                      int64(1901),
	"col_bit":                       int32(170),
	"col_point":                     "POINT(1 2)",
	"col_time":                      "12:34:56.123456",
	"col_datetime_fsp0":             arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 1, 0, time.UTC).UnixMicro()),
	"col_datetime_fsp3":             arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573000000, time.UTC).UnixMicro()),
	"col_timestamp_fsp0":            arrow.Timestamp(time.Date(2023, 1, 1, 6, 30, 1, 0, time.UTC).UnixMicro()),
	"col_timestamp_fsp3":            arrow.Timestamp(time.Date(2023, 1, 1, 6, 30, 0, 573000000, time.UTC).UnixMicro()),
	"col_time_fsp0":                 "12:34:56",
	"col_tinyblob":                  []byte{0x00, 0xff, 0x01},
	"col_mediumblob":                []byte{0x89, 0x50, 0x4e, 0x47},
	"col_longblob":                  []byte{0xde, 0xad, 0xbe, 0xef},
	"col_geometry":                  "POINT(5 6)",
	"col_linestring":                "LINESTRING(0 0,1 1)",
	"col_polygon":                   "POLYGON((0 0,4 0,4 4,0 4,0 0))",
	"col_multipoint":                "MULTIPOINT((0 0),(1 1))",
	"col_multilinestring":           "MULTILINESTRING((0 0,1 1),(2 2,3 3))",
	"col_multipolygon":              "MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)))",
	"col_geomcollection":            "GEOMETRYCOLLECTION(POINT(1 1),LINESTRING(0 0,1 1))",
	"col_date_edge":                 arrow.Date32FromTime(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)),
	"col_datetime_edge":             arrow.Timestamp(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_timestamp_edge":            arrow.Timestamp(time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC).UnixMicro()),
	"price_double_max":              float64(1.7976931348623157e308),
	"price_double_tiny":             float64(2.2250738585072014e-308),
	"price_double_negzero":          float64(0),
	"price_float_max":               float32(3.4e38),
	"col_decimal_neg":               testutils.Decimal("-99999999999999.9999"),
	"name_text_special":             "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"name_text_empty":               "",
	"name_longtext_big":             strings.Repeat("x", 100000),
	"col_null_to_val":               nil,
	"col_val_to_null":               int32(5),
	"col_null_stay":                 nil,
	"col_null_tinyint":              nil,
	"col_null_decimal":              nil,
	"col_null_double":               nil,
	"col_null_text":                 nil,
	"col_null_varchar":              nil,
	"col_null_date":                 nil,
	"col_null_datetime":             nil,
	"col_null_timestamp":            nil,
	"col_null_enum":                 nil,
	"col_null_blob":                 nil,
	"col_val_to_null_text":          "x",
	"col_val_to_null_datetime":      arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_val_to_null_decimal":       testutils.Decimal("2.5000"),
}

// ExpectedFilteredData is the filtered seed rows (998 and 999) as synced: row 1's expected values with
// mysqlFilteredOverrides on top.
var ExpectedFilteredData = func() map[string]any {
	_, expected := mysqlOverriddenRow(mysqlFilteredOverrides)
	return expected
}()

// ExpectedUpdatedData is row 1 after the update case: row 1's expected values with mysqlUpdateOverrides on top.
func ExpectedUpdatedData() map[string]interface{} {
	_, expected := mysqlOverriddenRow(mysqlUpdateOverrides)
	return expected
}

var MySQLToDestinationSchema = map[string]string{
	"id":                    "bigint",
	"id_bigint":             "bigint",
	"id_int":                "int",
	"id_cursor":             "int",
	"id_cursor_binary":      "binary(16)",
	"id_cursor_decimal":     "decimal(20,4)",
	"id_int_unsigned":       "bigint",
	"id_integer":            "int",
	"id_integer_unsigned":   "bigint",
	"id_mediumint":          "mediumint",
	"id_mediumint_unsigned": "unsigned mediumint",
	"id_smallint":           "smallint",
	"id_smallint_unsigned":  "unsigned smallint",
	"id_tinyint":            "tinyint",
	"id_tinyint_unsigned":   "unsigned tinyint",
	// the unsigned maxima only fit their mapped type once the sign extension is masked off
	"id_tinyint_unsigned_max":       "unsigned tinyint",
	"id_smallint_unsigned_max":      "unsigned smallint",
	"id_mediumint_unsigned_max":     "unsigned mediumint",
	"id_mediumint_unsigned_signbit": "unsigned mediumint",
	"id_int_unsigned_max":           "bigint",
	"id_bigint_unsigned":            "bigint",
	"id_bigint_unsigned_signbit":    "bigint",
	"id_bigint_unsigned_max":        "bigint",
	"price_decimal":                 "decimal(18,4)",
	"amount_decimal_9_2":            "decimal(9,2)",
	"amount_decimal_unsigned":       "decimal(10,2)",
	"amount_decimal_20_15":          "decimal(20,15)",
	"amount_decimal_38_30":          "decimal(38,30)",
	"amount_decimal_39_0":           "decimal(39,0)",
	"amount_decimal_65_30":          "decimal(65,30)",
	"price_double":                  "double",
	"price_double_precision":        "double",
	"price_float":                   "float",
	"price_numeric":                 "decimal(10,2)",
	"price_real":                    "double",
	"name_char":                     "char",
	"name_varchar":                  "varchar",
	"name_text":                     "text",
	"name_tinytext":                 "tinytext",
	"name_mediumtext":               "mediumtext",
	"name_longtext":                 "longtext",
	"created_date":                  "datetime",
	"created_timestamp":             "timestamp",
	"is_active":                     "tinyint",
	"long_varchar":                  "mediumtext",
	"name_bool":                     "tinyint",
	"status":                        "enum",
	"priority":                      "enum",
	"name_latin1":                   "varchar",
	"name_ucs2":                     "varchar",
	"name_utf16le":                  "varchar",
	"name_latin1_cp1252":            "varchar",
	"text_latin1_cp1252":            "text",
	"grade":                         "enum",
	"tags":                          "set",
	"permissions":                   "set",
	"data_fixed_binary":             "binary(16)",
	"data_fixed_binary_utf8":        "binary(8)",
	"data_varbinary":                "varbinary",
	"data_blob":                     "blob",
	"id_tinyint_edge":               "tinyint",
	"id_smallint_edge":              "smallint",
	"id_mediumint_edge":             "mediumint",
	"id_int_edge":                   "int",
	"id_bigint_edge":                "bigint",
	"col_year":                      "year",
	"col_bit":                       "bit",
	"col_point":                     "point",
	"col_time":                      "time",
	"col_datetime_fsp0":             "datetime",
	"col_datetime_fsp3":             "datetime",
	"col_timestamp_fsp0":            "timestamp",
	"col_timestamp_fsp3":            "timestamp",
	"col_time_fsp0":                 "time",
	"col_tinyblob":                  "tinyblob",
	"col_mediumblob":                "mediumblob",
	"col_longblob":                  "longblob",
	"col_geometry":                  "geometry",
	"col_linestring":                "linestring",
	"col_polygon":                   "polygon",
	"col_multipoint":                "multipoint",
	"col_multilinestring":           "multilinestring",
	"col_multipolygon":              "multipolygon",
	"col_geomcollection":            "geometrycollection",
	"col_date_edge":                 "date",
	"col_datetime_edge":             "datetime",
	"col_timestamp_edge":            "timestamp",
	"price_double_max":              "double",
	"price_double_tiny":             "double",
	"price_double_negzero":          "double",
	"price_float_max":               "float",
	"col_decimal_neg":               "decimal(18,4)",
	"name_text_special":             "text",
	"name_text_empty":               "text",
	"name_longtext_big":             "longtext",
	"col_null_to_val":               "int",
	"col_val_to_null":               "int",
	"col_null_stay":                 "int",
	"col_null_tinyint":              "tinyint",
	"col_null_decimal":              "decimal(18,4)",
	"col_null_double":               "double",
	"col_null_text":                 "text",
	"col_null_varchar":              "varchar",
	"col_null_date":                 "date",
	"col_null_datetime":             "datetime",
	"col_null_timestamp":            "timestamp",
	"col_null_enum":                 "enum",
	"col_null_blob":                 "blob",
	"col_val_to_null_text":          "text",
	"col_val_to_null_datetime":      "datetime",
	"col_val_to_null_decimal":       "decimal(18,4)",
}

var EvolvedMySQLToDestinationSchema = map[string]string{
	"id":                    "bigint",
	"id_bigint":             "bigint",
	"id_int":                "bigint",
	"id_cursor":             "int",
	"id_cursor_binary":      "binary(16)",
	"id_cursor_decimal":     "decimal(20,4)",
	"id_int_unsigned":       "bigint",
	"id_integer":            "int",
	"id_integer_unsigned":   "bigint",
	"id_mediumint":          "mediumint",
	"id_mediumint_unsigned": "unsigned mediumint",
	"id_smallint":           "smallint",
	"id_smallint_unsigned":  "unsigned smallint",
	"id_tinyint":            "tinyint",
	"id_tinyint_unsigned":   "unsigned tinyint",
	// the unsigned maxima only fit their mapped type once the sign extension is masked off
	"id_tinyint_unsigned_max":       "unsigned tinyint",
	"id_smallint_unsigned_max":      "unsigned smallint",
	"id_mediumint_unsigned_max":     "unsigned mediumint",
	"id_mediumint_unsigned_signbit": "unsigned mediumint",
	"id_int_unsigned_max":           "bigint",
	"id_bigint_unsigned":            "bigint",
	"id_bigint_unsigned_signbit":    "bigint",
	"id_bigint_unsigned_max":        "bigint",
	"price_decimal":                 "decimal(20,4)",
	"amount_decimal_9_2":            "decimal(9,2)",
	"amount_decimal_unsigned":       "decimal(10,2)",
	"amount_decimal_20_15":          "decimal(20,15)",
	"amount_decimal_38_30":          "decimal(38,30)",
	"amount_decimal_39_0":           "decimal(39,0)",
	"amount_decimal_65_30":          "decimal(65,30)",
	"price_double":                  "double",
	"price_double_precision":        "double",
	"price_float":                   "double",
	"price_numeric":                 "decimal(10,2)",
	"price_real":                    "double",
	"name_char":                     "char",
	"name_varchar":                  "varchar",
	"name_text":                     "text",
	"name_tinytext":                 "tinytext",
	"name_mediumtext":               "mediumtext",
	"name_longtext":                 "longtext",
	"created_date":                  "datetime",
	"created_timestamp":             "timestamp",
	"is_active":                     "tinyint",
	"long_varchar":                  "mediumtext",
	"name_bool":                     "tinyint",
	"status":                        "enum",
	"priority":                      "enum",
	"name_latin1":                   "varchar",
	"name_ucs2":                     "varchar",
	"name_utf16le":                  "varchar",
	"name_latin1_cp1252":            "varchar",
	"text_latin1_cp1252":            "text",
	"grade":                         "enum",
	"tags":                          "set",
	"permissions":                   "set",
	"data_fixed_binary":             "binary(16)",
	"data_fixed_binary_utf8":        "binary(8)",
	"data_varbinary":                "varbinary",
	"data_blob":                     "blob",
	"includedcolumn":                "int",
	"id_tinyint_edge":               "tinyint",
	"id_smallint_edge":              "smallint",
	"id_mediumint_edge":             "mediumint",
	"id_int_edge":                   "int",
	"id_bigint_edge":                "bigint",
	"col_year":                      "year",
	"col_bit":                       "bit",
	"col_point":                     "point",
	"col_time":                      "time",
	"col_datetime_fsp0":             "datetime",
	"col_datetime_fsp3":             "datetime",
	"col_timestamp_fsp0":            "timestamp",
	"col_timestamp_fsp3":            "timestamp",
	"col_time_fsp0":                 "time",
	"col_tinyblob":                  "tinyblob",
	"col_mediumblob":                "mediumblob",
	"col_longblob":                  "longblob",
	"col_geometry":                  "geometry",
	"col_linestring":                "linestring",
	"col_polygon":                   "polygon",
	"col_multipoint":                "multipoint",
	"col_multilinestring":           "multilinestring",
	"col_multipolygon":              "multipolygon",
	"col_geomcollection":            "geometrycollection",
	"col_date_edge":                 "date",
	"col_datetime_edge":             "datetime",
	"col_timestamp_edge":            "timestamp",
	"price_double_max":              "double",
	"price_double_tiny":             "double",
	"price_double_negzero":          "double",
	"price_float_max":               "float",
	"col_decimal_neg":               "decimal(18,4)",
	"name_text_special":             "text",
	"name_text_empty":               "text",
	"name_longtext_big":             "longtext",
	"col_null_to_val":               "int",
	"col_val_to_null":               "int",
	"col_null_stay":                 "int",
	"col_null_tinyint":              "tinyint",
	"col_null_decimal":              "decimal(18,4)",
	"col_null_double":               "double",
	"col_null_text":                 "text",
	"col_null_varchar":              "varchar",
	"col_null_date":                 "date",
	"col_null_datetime":             "datetime",
	"col_null_timestamp":            "timestamp",
	"col_null_enum":                 "enum",
	"col_null_blob":                 "blob",
	"col_val_to_null_text":          "text",
	"col_val_to_null_datetime":      "datetime",
	"col_val_to_null_decimal":       "decimal(18,4)",
}
var ExpectedMySQLDefaultCDCColumnsSchema = map[string]string{
	"_cdc_timestamp":        "timestamp",
	"_cdc_binlog_file_name": "string",
	"_cdc_binlog_file_pos":  "bigint",
}

// MySQLTypeMapping maps the source types MySQLToDestinationSchema declare to the type they land as in
// the destination. A declared type missing here fails the suite with "No mapping defined".
var MySQLTypeMapping = map[string]string{
	"bigint":             "bigint",
	"bit":                "int",
	"point":              "string",
	"time":               "string",
	"tinyblob":           "binary",
	"mediumblob":         "binary",
	"longblob":           "binary",
	"geometry":           "string",
	"linestring":         "string",
	"polygon":            "string",
	"multipoint":         "string",
	"multilinestring":    "string",
	"multipolygon":       "string",
	"geometrycollection": "string",
	"binary(16)":         "fixed[16]",
	"binary(8)":          "fixed[8]",
	"blob":               "binary",
	"char":               "string",
	"datetime":           "timestamp_ntz",
	"date":               "date",
	"year":               "bigint",
	"decimal(10,2)":      "decimal(10,2)",
	"decimal(18,4)":      "decimal(18,4)",
	"decimal(20,4)":      "decimal(20,4)",
	"decimal(9,2)":       "decimal(9,2)",
	"decimal(20,15)":     "decimal(20,15)",
	"decimal(38,30)":     "decimal(38,30)",
	"decimal(39,0)":      "double",
	"decimal(65,30)":     "double",
	"double":             "double",
	"enum":               "string",
	"float":              "float",
	"int":                "int",
	"longtext":           "string",
	"mediumint":          "int",
	"mediumtext":         "string",
	"set":                "string",
	"smallint":           "int",
	"text":               "string",
	"timestamp":          "timestamp",
	"tinyint":            "int",
	"tinytext":           "string",
	"unsigned mediumint": "int",
	"unsigned smallint":  "int",
	"unsigned tinyint":   "int",
	"varbinary":          "binary",
	"varchar":            "string",
}

// multiTableSource gives the multi-table CDC suite its tables in the suite's database and reads the
// binlog position out of olake's state. MySQL keeps no acknowledged position of its own: olake's
// state file is the only one.
var multiTableSource = &integration.MultiTableSource{
	Exec: func(ctx context.Context, t *testing.T, conf *testutils.TestConfig, statements ...string) {
		t.Helper()
		db, err := sqlx.ConnectContext(ctx, "mysql", sourceConnString(conf))
		require.NoError(t, err, "failed to connect to mysql")
		defer func() { require.NoError(t, db.Close(), "failed to close mysql connection") }()
		for _, statement := range statements {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, "failed to execute %s", statement)
		}
	},
	Rows: func(ctx context.Context, t *testing.T, conf *testutils.TestConfig, table string) map[string]string {
		t.Helper()
		db, err := sqlx.ConnectContext(ctx, "mysql", sourceConnString(conf))
		require.NoError(t, err, "failed to connect to mysql")
		defer func() { require.NoError(t, db.Close(), "failed to close mysql connection") }()
		var rows []struct {
			ID  int64  `db:"id"`
			Val string `db:"val"`
		}
		require.NoError(t, db.SelectContext(ctx, &rows, fmt.Sprintf("SELECT id, val FROM %s", table)), "failed to read %s", table)
		out := make(map[string]string, len(rows))
		for _, row := range rows {
			out[fmt.Sprint(row.ID)] = row.Val
		}
		return out
	},
	// SavedPosition reads state.position and, when the checkpoint is a GTID one, state.gtid_set
	// (binlog.Binlog in drivers/mysql/internal/binlog). server_id, server_uuid and the schemas the
	// information_schema fallback caches are left out: they are not the position.
	SavedPosition: func(t *testing.T, globalState json.RawMessage) string {
		t.Helper()
		var global struct {
			State struct {
				Position struct {
					Name string `json:"Name"`
					Pos  uint32 `json:"Pos"`
				} `json:"position"`
				GTIDSet *string `json:"gtid_set"`
			} `json:"state"`
		}
		require.NoError(t, json.Unmarshal(globalState, &global), "failed to parse the mysql global state %s", globalState)
		position := global.State.Position
		require.Truef(t, position.Name != "" || global.State.GTIDSet != nil, "the mysql global state has no binlog position: %s", globalState)
		saved := fmt.Sprintf("%s:%d", position.Name, position.Pos)
		if global.State.GTIDSet != nil {
			saved += " gtid_set=" + *global.State.GTIDSet
		}
		return saved
	},
	RetryCountKey: "backoff_retry_count",
}
