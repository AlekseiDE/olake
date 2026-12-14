package postgres

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/performance"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/jmoiron/sqlx"
)

const (
	cdcPublicationName = "performance_publication"

	// memorySeedRows of about 250 bytes of values each make about 1.15 GiB of table: five chunks of the memory
	// test's 256 MiB, so two threads stay busy.
	memorySeedRows = 4_000_000
	// memoryUpdateRows is how many seeded rows memory_update changes. The CDC and incremental syncs' memory
	// grows with it, so their ChangesMemoryLimitMiB holds for this count only.
	memoryUpdateRows = 600_000
	// memoryToastRows values of memoryToastValueBytes, stored out of line (over Postgres' ~2 KB TOAST threshold),
	// make about 1.37 GB of table: six chunks. The memory test's 128 MiB byte cap ends a backfill batch at 2048
	// rows, well before the 10000-row cap, so the backfill writes 11 batches. The update of every row arrives as
	// two CDC batches of 10000 rows without their values, each read back in rounds within the 128 MiB budget.
	memoryToastRows       = 20_000
	memoryToastValueBytes = 64 * 1024
)

// performanceCDCStreams is the CDC stream set the performance suite drives, shared between the
// performance.TestHandler config and the perf operations below.
var performanceCDCStreams = []string{"trips_cdc", "fhv_trips_cdc"}

// connectSource connects to the database the suite's source config points at; the caller closes it.
func connectSource(ctx context.Context, t *testing.T, conf *testutils.TestConfig) *sqlx.DB {
	t.Helper()

	config := conf.SourceBaseConfig
	// A config without an ssl block is a remote one (the perf instances); those are reached over
	// TLS, which is what this connection assumed before it read the mode from the config at all.
	sslMode := config.Sub("ssl").String("mode")
	if sslMode == "" {
		sslMode = "require"
	}
	connStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		config.String("username"),
		config.String("password"),
		config.Host("host"),
		config.Int("port"),
		config.String("database"),
		sslMode,
	)
	db, err := sqlx.ConnectContext(ctx, "postgres", connStr)
	require.NoError(t, err, "failed to connect to postgres")
	return db
}

// ExecuteQuery runs operation on the source. A source-wide operation (the cases below) runs
// once; any other operation is a table operation and runs on every table in conf.Tables, in key
// order, through ExecuteTableQuery.
func ExecuteQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, operation string) {
	t.Helper()

	db := connectSource(ctx, t, conf)
	defer func() {
		require.NoError(t, db.Close(), "failed to close postgres connection")
	}()
	replicationSlot := conf.SourceBaseConfig.Sub("update_method").String("replication_slot")
	var query string

	switch operation {
	case "drop-all":
		query = `
			DO $$
			DECLARE r record;
			BEGIN
				FOR r IN
					SELECT n.nspname, c.relname, c.relkind
					FROM pg_class c
					JOIN pg_namespace n ON c.relnamespace = n.oid
					WHERE c.relkind IN ('r', 'm', 't', 'f', 'p')
					AND n.nspname NOT LIKE 'pg_%'
					AND n.nspname != 'information_schema'
				LOOP
					EXECUTE format('DROP %s IF EXISTS %I.%I CASCADE',
						CASE r.relkind
							WHEN 'm' THEN 'MATERIALIZED VIEW'
							WHEN 'f' THEN 'FOREIGN TABLE'
							ELSE 'TABLE'
						END, r.nspname, r.relname);
				END LOOP;
			END $$`

	case "reset_cdc_config":
		dropQuery := fmt.Sprintf(`SELECT pg_drop_replication_slot('%s')
						WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '%s');`, replicationSlot, replicationSlot)
		_, err := db.ExecContext(ctx, dropQuery)
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)

		createQuery := fmt.Sprintf(`SELECT pg_create_logical_replication_slot('%s', 'pgoutput');`, replicationSlot)
		_, err = db.ExecContext(ctx, createQuery)
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)

		_, err = db.ExecContext(ctx, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s;", cdcPublicationName))
		require.NoError(t, err, fmt.Sprintf("failed to drop publication %s", cdcPublicationName))

		_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE PUBLICATION %s FOR ALL TABLES;", cdcPublicationName))
		require.NoError(t, err, fmt.Sprintf("failed to create publication %s", cdcPublicationName))
		return

	case "setup_cdc":
		for _, cdcStream := range performanceCDCStreams {
			_, err := db.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE %s", cdcStream))
			require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		}
		return

	case "bulk_cdc_data_insert":
		// insert records in batches
		batchSize := 300_000
		totalRows := 15_000_000
		backfillStreams := performance.GetBackfillStreamsFromCDC(performanceCDCStreams)

		err := testutils.Concurrent(ctx, performanceCDCStreams, len(performanceCDCStreams), func(ctx context.Context, cdcStream string, executionNumber int) error {
			for offset := 0; offset < totalRows; offset += batchSize {
				query := fmt.Sprintf(
					`INSERT INTO %s
					 SELECT * FROM %s
					 ORDER BY id
					 LIMIT %d OFFSET %d`,
					cdcStream, backfillStreams[executionNumber], batchSize, offset,
				)
				if _, err := db.ExecContext(ctx, query); err != nil {
					return fmt.Errorf("stream: %s, offset: %d, error: %s", cdcStream, offset, err)
				}
			}
			return nil
		})
		require.NoError(t, err, fmt.Sprintf("failed to execute %s operation", operation), err)
		return

	case "create-slot":
		_, _ = db.ExecContext(ctx, fmt.Sprintf(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s' AND NOT active`, replicationSlot))
		query = fmt.Sprintf(`SELECT pg_create_logical_replication_slot('%s', 'pgoutput')`, replicationSlot)

	case "release-wal":
		// The postgres compose stack's olake_slot, which no test reads, keeps all WAL: move it to the end so the seeds' WAL
		// is freed. A logical slot frees WAL only up to a point the previous advance found, so it is advanced twice,
		// after a CHECKPOINT that writes such a point; the last CHECKPOINT removes the freed WAL.
		query = `CHECKPOINT;
			SELECT pg_replication_slot_advance(slot_name, pg_current_wal_lsn()) FROM pg_replication_slots
			WHERE slot_name = 'olake_slot' AND NOT active;
			CHECKPOINT;
			SELECT pg_replication_slot_advance(slot_name, pg_current_wal_lsn()) FROM pg_replication_slots
			WHERE slot_name = 'olake_slot' AND NOT active;
			CHECKPOINT`

	case "drop-slot":
		// Asserted like every other op: the NOT-active guard makes "nothing to drop" a no-op,
		// so an error here means the cleanup itself is broken.
		query = fmt.Sprintf(`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s' AND NOT active`, replicationSlot)

	default:
		for _, tableKey := range conf.TableKeys(t) {
			ExecuteTableQuery(ctx, t, conf, tableKey, operation)
		}
		return
	}

	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "Failed to execute %s operation", operation)
}

// ExecuteTableQuery runs a table operation on the one table keyed by tableKey, named with
// conf.TableName(tableKey).
func ExecuteTableQuery(ctx context.Context, t *testing.T, conf *testutils.TestConfig, tableKey, operation string) {
	t.Helper()

	db := connectSource(ctx, t, conf)
	defer func() {
		require.NoError(t, db.Close(), "failed to close postgres connection")
	}()

	// integration test uses only one stream for testing
	integrationTestTable := conf.TableName(tableKey)
	var query string

	switch operation {
	case "create":
		id := strings.ToLower(rand.Text())
		query = fmt.Sprintf(`
			SELECT pg_advisory_xact_lock(7771);
			CREATE EXTENSION IF NOT EXISTS hstore;
			DO $$ BEGIN CREATE TYPE olake_mood AS ENUM ('sad', 'ok', 'happy'); EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$;
			CREATE TABLE IF NOT EXISTS %[1]s (
				col_bigint BIGINT,
				col_cursor INT,
				col_cursor_decimal NUMERIC(20,4),
				col_bigserial BIGINT GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME seq_%[2]s),
				col_bool BOOLEAN,
				col_char CHAR(1),
				col_character CHAR(10),
				col_character_varying VARCHAR(50),
				col_date DATE,
				col_decimal NUMERIC(18,4),
				col_double_precision DOUBLE PRECISION,
				col_float4 REAL,
				col_int INT,
				col_int2 SMALLINT,
				col_integer INTEGER,
				col_interval INTERVAL,
				col_json JSON,
				col_jsonb JSONB,
				col_name NAME,
				col_numeric NUMERIC,
				-- past 38 digits lands as a double, as does a negative scale whose whole numbers pass 38 digits; otherwise
				-- a negative scale maps to decimal(12,0) and a scale past the precision, all fractions, to decimal(5,5)
				col_numeric_wide NUMERIC(40,2),
				col_numeric_rounded NUMERIC(10,-2),
				col_numeric_tiny NUMERIC(3,5),
				col_numeric_rounded_wide NUMERIC(38,-5),
				col_real REAL,
				col_text TEXT,
				col_toast TEXT,
				col_timestamp TIMESTAMP,
				col_timestamptz TIMESTAMPTZ,
				col_uuid UUID,
				col_varbit VARBIT(20),
				col_xml XML,
				col_point POINT,
				col_polygon POLYGON,
				col_circle CIRCLE,
				col_int2_edge SMALLINT,
				col_int4_edge INTEGER,
				col_int8_edge BIGINT,
				col_float8_max DOUBLE PRECISION,
				col_float8_tiny DOUBLE PRECISION,
				col_float8_negzero DOUBLE PRECISION,
				col_float4_max REAL,
				col_numeric_38 NUMERIC(38,0),
				col_text_empty TEXT,
				col_text_special TEXT,
				col_text_long TEXT,
				col_date_edge DATE,
				col_ts_edge TIMESTAMP,
				col_tstz_offset TIMESTAMPTZ,
				col_jsonb_nested JSONB,
				col_json_nullable JSON,
				col_bool_null BOOLEAN,
				col_null_to_val INT,
				col_val_to_null INT,
				col_null_stay INT,
				col_null_bigint BIGINT,
				col_null_numeric NUMERIC(18,4),
				col_null_double DOUBLE PRECISION,
				col_null_text TEXT,
				col_null_date DATE,
				col_null_ts TIMESTAMP,
				col_null_uuid UUID,
				col_val_to_null_text TEXT,
				col_val_to_null_ts TIMESTAMP,
				col_val_to_null_numeric NUMERIC(18,4),
				col_float_nan DOUBLE PRECISION,
				col_float_inf DOUBLE PRECISION,
				col_time TIME,
				col_timetz TIMETZ,
				col_money MONEY,
				col_inet INET,
				col_cidr CIDR,
				col_macaddr MACADDR,
				col_macaddr8 MACADDR8,
				col_bit BIT(8),
				col_box BOX,
				col_line LINE,
				col_lseg LSEG,
				col_path PATH,
				col_tsvector TSVECTOR,
				col_tsquery TSQUERY,
				col_tsrange TSRANGE,
				col_pg_lsn PG_LSN,
				col_enum olake_mood,
				col_hstore HSTORE,
				CONSTRAINT pkey_%[2]s PRIMARY KEY (col_bigserial),
				CONSTRAINT key_%[2]s UNIQUE (col_bigserial),
				excludedColumn INT NULL
			);
			-- Keep long col_toast values uncompressed in Postgres' separate TOAST storage, so an UPDATE that leaves col_toast unchanged does not resend it.
			ALTER TABLE %[1]s ALTER COLUMN col_toast SET STORAGE EXTERNAL`, integrationTestTable, id)

	case "drop":
		query = fmt.Sprintf("DROP TABLE IF EXISTS %s", integrationTestTable)

	case "clean":
		query = fmt.Sprintf("DELETE FROM %s", integrationTestTable)

	case "add":
		insertTestData(ctx, t, db, integrationTestTable, "varchar_val")
		return // Early return since we handle all inserts in the helper function

	case "insert":
		insertCDCRows(ctx, t, db, integrationTestTable, "varchar_val")
		return

	case "insert_2pc":
		query = fmt.Sprintf(`
			INSERT INTO %s (
				col_cursor, col_cursor_decimal, col_bigint, col_bool, col_char, col_character,
				col_character_varying, col_date, col_decimal,
				col_double_precision, col_float4, col_int, col_int2,
				col_integer, col_interval, col_json, col_jsonb,
				col_name, col_numeric, col_real, col_text,
				col_timestamp, col_timestamptz, col_uuid, col_varbit, col_xml,
				col_point, col_polygon, col_circle, col_numeric_wide, col_numeric_rounded, col_numeric_tiny, col_numeric_rounded_wide,
				col_int2_edge, col_int4_edge, col_int8_edge, col_float8_max, col_float8_tiny, col_float8_negzero, col_float4_max, col_numeric_38, col_text_empty, col_text_special, col_text_long, col_date_edge, col_ts_edge, col_tstz_offset, col_jsonb_nested, col_json_nullable, col_bool_null, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_numeric, col_null_double, col_null_text, col_null_date, col_null_ts, col_null_uuid, col_val_to_null_text, col_val_to_null_ts, col_val_to_null_numeric, col_float_nan, col_float_inf, col_time, col_timetz, col_money, col_inet, col_cidr, col_macaddr, col_macaddr8, col_bit, col_box, col_line, col_lseg, col_path, col_tsvector, col_tsquery, col_tsrange, col_pg_lsn, col_enum, col_hstore
			) VALUES (
				7, 7, 123456789012345, TRUE, 'c', 'charac_val',
				'varchar_val', '2023-01-01', 123.45,
				123.456789, 123.45, 123, 123, 12345,
				'1 hour', '{"key": "value"}', '{"key": "value"}',
				'test_name', 123.45, 123.45, 'sample text',
				'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605+00',
				'123e4567-e89b-12d3-a456-426614174000', B'101010',
				'<tag>value</tag>',
				'(10.5,20.5)'::point,
				'((0,0),(10,0),(10,10),(0,10),(0,0))'::polygon,
				'<(5,5),3.5>'::circle, 12345678901234567890123456789012345678.12, 12345678, 0.00123, 1234567890123456789012345678901234567800000,
				-32768, -2147483648, -9223372036854775808, '1.7976931348623157e308', '5e-324', '-0', '3.4028235e38', 99999999999999999999999999999999999999, '', E'line1\nline2\ttab \"q\" ''s'' \\ back 世界🎉', repeat('x', 100000), '0001-01-01', '0001-01-01 00:00:00', '2024-06-15 10:30:00+14:00', '{"a": [1, null, {"b": "c"}], "d": {"e": null}}', NULL, NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'x', '2023-01-01 00:00:00', 2.5, 'NaN', 'Infinity', '12:34:56.123456', '12:34:56.123456+05:30', '1234.56', '192.168.1.5/24', '192.168.100.128/25', '08:00:2b:01:02:03', '08:00:2b:01:02:03:04:05', B'10101010', '((1,2),(3,4))', '{1,2,3}', '[(1,2),(3,4)]', '[(1,2),(3,4)]', 'a fat cat', 'fat & rat', '[2023-01-01 00:00:00,2023-01-02 00:00:00)', '16/B374D848', 'happy', '"a"=>"1", "b"=>"2"'
			)`, integrationTestTable)

	case "update":
		query = updateQuery(integrationTestTable, "updated val")

	case "delete":
		query = fmt.Sprintf("DELETE FROM %s WHERE col_bigserial = 1", integrationTestTable)

	case "evolve-schema":
		// col_decimal widens its precision, which iceberg promotes in place, its identity partitions included
		query = fmt.Sprintf(`ALTER TABLE %s ALTER COLUMN col_int TYPE BIGINT, ALTER COLUMN col_float4 TYPE FLOAT, ALTER COLUMN col_decimal TYPE NUMERIC(20,4), ADD COLUMN includedColumn INTEGER`, integrationTestTable)

	case "rolling_seed":
		// bulk-load incompressible random payloads into col_text so the parquet output far
		// exceeds the small roll threshold and is split into many files.
		query = fmt.Sprintf(`INSERT INTO %s (col_text)
			SELECT md5(random()::text) || md5(random()::text) || md5(random()::text)
			FROM generate_series(1, %d)`, integrationTestTable, integration.RollingSeedRows)

	case "memory_seed":
		// An orders-style row of 15 columns and about 250 bytes of values, the width of a typical application table.
		query = fmt.Sprintf(`
			CREATE TABLE %[1]s (
				id BIGSERIAL PRIMARY KEY, col_int INT, col_bigint BIGINT, col_text TEXT,
				col_ts TIMESTAMPTZ, col_numeric NUMERIC(12, 2), col_bool BOOLEAN, col_uuid UUID,
				col_status VARCHAR(20), col_email VARCHAR(255), col_name VARCHAR(100), col_address TEXT,
				col_city VARCHAR(64), col_postal_code VARCHAR(16), col_json JSONB
			);
			INSERT INTO %[1]s (col_int, col_bigint, col_text, col_ts, col_numeric, col_bool, col_uuid,
				col_status, col_email, col_name, col_address, col_city, col_postal_code, col_json)
			SELECT g, g * 7, md5(g::text), now() - g * interval '1 second', g / 3.0, g %% 2 = 0, gen_random_uuid(),
				(ARRAY['pending', 'paid', 'shipped', 'delivered', 'cancelled', 'refunded'])[g %% 6 + 1],
				'user' || g || '@mail' || g %% 97 || '.example.com',
				left(md5(g::text || 'name'), 10 + g %% 13),
				g %% 9999 + 1 || ' ' || left(md5(g::text || 'street') || md5(g::text || 'road'), 20 + g %% 41) || ' Street',
				(ARRAY['Mumbai', 'San Francisco', 'Berlin', 'Sao Paulo', 'Tokyo', 'Toronto'])[g %% 6 + 1],
				lpad((g %% 1000000)::text, 6, '0'),
				CASE WHEN g %% 10 >= 3 THEN jsonb_build_object('source', (ARRAY['web', 'ios', 'android'])[g %% 3 + 1],
					'device', (ARRAY['mobile', 'desktop', 'tablet'])[g %% 3 + 1], 'coupon', 'SAVE' || g %% 50) END
			FROM generate_series(1, %[2]d) AS g`, integrationTestTable, memorySeedRows)

	case "memory_update":
		// col_ts = now() puts the rows past the incremental cursor, the highest col_ts the backfill read.
		query = fmt.Sprintf("UPDATE %s SET col_ts = now() WHERE id <= %d", integrationTestTable, memoryUpdateRows)

	case "memory_toast_seed":
		query = fmt.Sprintf(`
			CREATE TABLE %[1]s (id BIGSERIAL PRIMARY KEY, col_ts TIMESTAMPTZ, col_toast TEXT);
			-- Out of line and uncompressed, so an UPDATE that leaves col_toast unchanged does not resend it.
			ALTER TABLE %[1]s ALTER COLUMN col_toast SET STORAGE EXTERNAL;
			-- Distinct md5 blocks, so the writers cannot compress a value away; the subquery must use g to run per row.
			INSERT INTO %[1]s (col_ts, col_toast)
			SELECT now() - g * interval '1 second', (SELECT string_agg(md5(g::text || ':' || i::text), '') FROM generate_series(1, %[3]d) AS i)
			FROM generate_series(1, %[2]d) AS g`,
			integrationTestTable, memoryToastRows, memoryToastValueBytes/32)

	case "memory_toast_update":
		query = fmt.Sprintf("UPDATE %s SET col_ts = now()", integrationTestTable)

	default:
		t.Fatalf("Unsupported operation: %s", operation)
	}

	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "Failed to execute %s operation", operation)
}

// insertCDCRows inserts the row the CDC insert case syncs, with varcharVal in its varchar column, and a row the filter drops.
func insertCDCRows(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, varcharVal string) {
	t.Helper()
	query := fmt.Sprintf(`
		INSERT INTO %s (
			col_cursor, col_cursor_decimal, col_bigint, col_bool, col_char, col_character,
			col_character_varying, col_date, col_decimal,
			col_double_precision, col_float4, col_int, col_int2,
			col_integer, col_interval, col_json, col_jsonb,
			col_name, col_numeric, col_real, col_text,
			col_timestamp, col_timestamptz, col_uuid, col_varbit, col_xml,
			col_point, col_polygon, col_circle, col_numeric_wide, col_numeric_rounded, col_numeric_tiny, col_numeric_rounded_wide,
			col_int2_edge, col_int4_edge, col_int8_edge, col_float8_max, col_float8_tiny, col_float8_negzero, col_float4_max, col_numeric_38, col_text_empty, col_text_special, col_text_long, col_date_edge, col_ts_edge, col_tstz_offset, col_jsonb_nested, col_json_nullable, col_bool_null, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_numeric, col_null_double, col_null_text, col_null_date, col_null_ts, col_null_uuid, col_val_to_null_text, col_val_to_null_ts, col_val_to_null_numeric, col_float_nan, col_float_inf, col_time, col_timetz, col_money, col_inet, col_cidr, col_macaddr, col_macaddr8, col_bit, col_box, col_line, col_lseg, col_path, col_tsvector, col_tsquery, col_tsrange, col_pg_lsn, col_enum, col_hstore,
			excludedColumn
		) VALUES (
			6, 6, 123456789012345, TRUE, 'c', 'charac_val',
			'%[2]s', '2023-01-01', 123.45,
			123.456789, 123.45, 123, 123, 12345,
			'1 hour', '{"key": "value"}', '{"key": "value"}',
			'test_name', 123.45, 123.45, 'sample text',
			'2023-01-01 12:00:00.573605', '2023-01-01 12:00:00.573605+00',
			'123e4567-e89b-12d3-a456-426614174000', B'101010',
			'<tag>value</tag>',
			'(10.5,20.5)'::point,
			'((0,0),(10,0),(10,10),(0,10),(0,0))'::polygon,
			'<(5,5),3.5>'::circle, 12345678901234567890123456789012345678.12, 12345678, 0.00123, 1234567890123456789012345678901234567800000,
			-32768, -2147483648, -9223372036854775808, '1.7976931348623157e308', '5e-324', '-0', '3.4028235e38', 99999999999999999999999999999999999999, '', E'line1\nline2\ttab \"q\" ''s'' \\ back 世界🎉', repeat('x', 100000), '0001-01-01', '0001-01-01 00:00:00', '2024-06-15 10:30:00+14:00', '{"a": [1, null, {"b": "c"}], "d": {"e": null}}', NULL, NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'x', '2023-01-01 00:00:00', 2.5, 'NaN', 'Infinity', '12:34:56.123456', '12:34:56.123456+05:30', '1234.56', '192.168.1.5/24', '192.168.100.128/25', '08:00:2b:01:02:03', '08:00:2b:01:02:03:04:05', B'10101010', '((1,2),(3,4))', '{1,2,3}', '[(1,2),(3,4)]', '[(1,2),(3,4)]', 'a fat cat', 'fat & rat', '[2023-01-01 00:00:00,2023-01-02 00:00:00)', '16/B374D848', 'happy', '"a"=>"1", "b"=>"2"',
			101
		)`, tableName, varcharVal)
	_, err := db.ExecContext(ctx, query)
	require.NoError(t, err, "Failed to execute insert operation")
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredQuery := fmt.Sprintf(`
		INSERT INTO %s (
			col_cursor, col_cursor_decimal, col_bigint, col_bool, col_char, col_character,
			col_character_varying, col_date, col_decimal,
			col_double_precision, col_float4, col_int, col_int2,
			col_integer, col_interval, col_json, col_jsonb,
			col_name, col_numeric, col_real, col_text,
			col_timestamp, col_timestamptz, col_uuid, col_varbit, col_xml,
			col_point, col_polygon, col_circle, col_numeric_wide, col_numeric_rounded, col_numeric_tiny, col_numeric_rounded_wide,
			excludedColumn
		) VALUES (
			-1, 9999999999999999.9999, 111111111111111, FALSE, 'x', 'filtered',
			'filtered_val', '2021-06-15', 50.123,
			50.123, 50.0, 0, 0, 0,
			'0 hours', '{"filtered": true}', '{"filtered": true}',
			'filtered_name', 50.123, 50.0, 'filtered text',
			'2021-06-15 10:00:00', '2021-06-15 10:00:00+00',
			'00000000-0000-0000-0000-000000000000', B'000000',
			'<filtered>value</filtered>',
			'(0.0,0.0)'::point,
			'((0,0),(0,0),(0,0),(0,0),(0,0))'::polygon,
			'<(0,0),0.0>'::circle, 0, 0, 0, 0,
			200
		)`, tableName)
	_, err = db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

// updateQuery is the statement of the update case, with updatedVarchar in the varchar column.
func updateQuery(tableName, updatedVarchar string) string {
	return fmt.Sprintf(`
		UPDATE %s SET
			col_bigint = 123456789012340,
			col_bool = FALSE,
			col_char = 'd',
			col_character = 'update_val',
			col_character_varying = '%[2]s',
			col_date = '2024-07-01',
			col_decimal = 12345678901234.5678,
			col_double_precision = 987.654321,
			col_float4 = 543.21,
			col_int = 321,
			col_cursor = NULL,
			col_cursor_decimal = NULL,
			col_int2 = 321,
			col_integer = 54321,
			col_interval = '2 hours',
			col_json = '{"new": "json"}',
			col_jsonb = '{"new": "jsonb"}',
			col_name = 'updated_name',
			col_numeric = 321.00,
			col_real = 321.00,
			col_text = 'updated text',
			col_timestamp = '2024-07-01 15:30:00.573605',
			col_timestamptz = '2024-07-01 15:30:00.573605+00',
			col_uuid = '00000000-0000-0000-0000-000000000000',
			col_varbit = B'111000',
			col_xml = '<updated>value</updated>',
			col_point = '(15.5,25.5)'::point,
			col_polygon = '((5,5),(15,5),(15,15),(5,15),(5,5))'::polygon,
			col_circle = '<(10,10),5.5>'::circle,
			col_numeric_wide = 98765432109876543210987654321098765432.98,
			col_numeric_rounded = 87654321,
			col_numeric_tiny = 0.00456,
			col_numeric_rounded_wide = 9876543210987654321098765432109876543200000,
			excludedColumn = 102,
			includedColumn = 202,
			col_int2_edge = 32767,
			col_int4_edge = 2147483647,
			col_int8_edge = 9223372036854775807,
			col_float8_max = '-1.7976931348623157e308',
			col_float8_tiny = '-5e-324',
			col_float8_negzero = '0',
			col_float4_max = '-3.4028235e38',
			col_numeric_38 = -99999999999999999999999999999999999999,
			col_text_empty = NULL,
			col_text_special = '',
			col_text_long = 'short',
			col_date_edge = '9999-12-31',
			col_ts_edge = '9999-12-31 23:59:59.999999',
			col_tstz_offset = '2024-06-15 10:30:00-12:00',
			col_jsonb_nested = '{}',
			col_json_nullable = '{}',
			col_bool_null = TRUE,
			col_null_to_val = 5,
			col_val_to_null = NULL,
			col_null_stay = NULL,
			col_null_bigint = 9223372036854775807,
			col_null_numeric = -1.5,
			col_null_double = 1.5,
			col_null_text = '',
			col_null_date = '2024-01-01',
			col_null_ts = '2024-01-01 00:00:00',
			col_null_uuid = '123e4567-e89b-12d3-a456-426614174000',
			col_val_to_null_text = NULL,
			col_val_to_null_ts = NULL,
			col_val_to_null_numeric = NULL,
			col_float_nan = 'Infinity',
			col_float_inf = '-Infinity',
			col_time = '23:59:59',
			col_timetz = '01:02:03-08:00',
			col_money = '-99.99',
			col_inet = '10.0.0.1',
			col_cidr = '10.1.0.0/16',
			col_macaddr = '08:00:2b:ff:fe:01',
			col_macaddr8 = '08:00:2b:ff:fe:01:02:03',
			col_bit = B'01010101',
			col_box = '((0,0),(5,5))',
			col_line = '{4,5,6}',
			col_lseg = '[(5,6),(7,8)]',
			col_path = '((1,1),(2,2),(3,1))',
			col_tsvector = 'sat on mat',
			col_tsquery = 'cat | dog',
			col_tsrange = '(2024-01-01 00:00:00,2024-06-01 00:00:00]',
			col_pg_lsn = '0/16B3748',
			col_enum = 'sad',
			col_hstore = '"c"=>"3"'
		WHERE col_bigserial = 1`, tableName, updatedVarchar)
}

// insertTestData inserts test data into the specified table
func insertTestData(ctx context.Context, t *testing.T, db *sqlx.DB, tableName, varcharVal string) {
	t.Helper()

	for i := 1; i <= 5; i++ {
		query := fmt.Sprintf(`
		INSERT INTO %s (
			col_cursor, col_cursor_decimal, col_bigint, col_bigserial, col_bool, col_char, col_character,
			col_character_varying, col_date, col_decimal,
			col_double_precision, col_float4, col_int, col_int2, col_integer,
			col_interval, col_json, col_jsonb, col_name, col_numeric,
			col_real, col_text, col_toast, col_timestamp, col_timestamptz,
			col_uuid, col_varbit, col_xml,
			col_point, col_polygon, col_circle, col_numeric_wide, col_numeric_rounded, col_numeric_tiny, col_numeric_rounded_wide,
			col_int2_edge, col_int4_edge, col_int8_edge, col_float8_max, col_float8_tiny, col_float8_negzero, col_float4_max, col_numeric_38, col_text_empty, col_text_special, col_text_long, col_date_edge, col_ts_edge, col_tstz_offset, col_jsonb_nested, col_json_nullable, col_bool_null, col_null_to_val, col_val_to_null, col_null_stay, col_null_bigint, col_null_numeric, col_null_double, col_null_text, col_null_date, col_null_ts, col_null_uuid, col_val_to_null_text, col_val_to_null_ts, col_val_to_null_numeric, col_float_nan, col_float_inf, col_time, col_timetz, col_money, col_inet, col_cidr, col_macaddr, col_macaddr8, col_bit, col_box, col_line, col_lseg, col_path, col_tsvector, col_tsquery, col_tsrange, col_pg_lsn, col_enum, col_hstore,
			excludedColumn
		) VALUES (
			%[2]d, %[2]d, 123456789012345, DEFAULT, TRUE, 'c', 'charac_val',
			'%[4]s', '2023-01-01', 123.45,
			123.456789, 123.45, 123, 123, 12345, '1 hour', '{"key": "value"}',
			'{"key": "value"}', 'test_name', 123.45, 123.45,
			'sample text', repeat('t', %[3]d), '2023-01-01 12:00:00.573605',
			'2023-01-01 12:00:00.573605+00',
			'123e4567-e89b-12d3-a456-426614174000', B'101010',
			'<tag>value</tag>',
			'(10.5,20.5)'::point,
			'((0,0),(10,0),(10,10),(0,10),(0,0))'::polygon,
			'<(5,5),3.5>'::circle, 12345678901234567890123456789012345678.12, 12345678, 0.00123, 1234567890123456789012345678901234567800000,
			-32768, -2147483648, -9223372036854775808, '1.7976931348623157e308', '5e-324', '-0', '3.4028235e38', 99999999999999999999999999999999999999, '', E'line1\nline2\ttab \"q\" ''s'' \\ back 世界🎉', repeat('x', 100000), '0001-01-01', '0001-01-01 00:00:00', '2024-06-15 10:30:00+14:00', '{"a": [1, null, {"b": "c"}], "d": {"e": null}}', NULL, NULL, NULL, 5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'x', '2023-01-01 00:00:00', 2.5, 'NaN', 'Infinity', '12:34:56.123456', '12:34:56.123456+05:30', '1234.56', '192.168.1.5/24', '192.168.100.128/25', '08:00:2b:01:02:03', '08:00:2b:01:02:03:04:05', B'10101010', '((1,2),(3,4))', '{1,2,3}', '[(1,2),(3,4)]', '[(1,2),(3,4)]', 'a fat cat', 'fat & rat', '[2023-01-01 00:00:00,2023-01-02 00:00:00)', '16/B374D848', 'happy', '"a"=>"1", "b"=>"2"',
			100
		)`, tableName, i, integration.ToastValueLength, varcharVal)

		_, err := db.ExecContext(ctx, query)
		require.NoError(t, err, "Failed to insert test data")
	}
	// insert a filtered doc, it would be filtered out by the filter, won't be synced into the destination
	filteredQuery := fmt.Sprintf(`
		INSERT INTO %s (
			col_cursor, col_cursor_decimal, col_bigint, col_bigserial, col_bool, col_char, col_character,
			col_character_varying, col_date, col_decimal,
			col_double_precision, col_float4, col_int, col_int2, col_integer,
			col_interval, col_json, col_jsonb, col_name, col_numeric,
			col_real, col_text, col_timestamp, col_timestamptz,
			col_uuid, col_varbit, col_xml,
			col_point, col_polygon, col_circle, col_numeric_wide, col_numeric_rounded, col_numeric_tiny, col_numeric_rounded_wide,
			excludedColumn
		) VALUES (
			-1, -1, 111111111111111, DEFAULT, FALSE, 'x', 'filtered',
			'filtered_val', '2021-06-15', 500234.123,
			500234.123, 500234.0, 0, 0, 0, '0 hours', '{"filtered": true}',
			'{"filtered": true}', 'filtered_name', 500234.123, 500234.0,
			'filtered text', '2021-06-15 10:00:00',
			'2021-06-15 10:00:00+00',
			'00000000-0000-0000-0000-000000000000', B'000000',
			'<filtered>value</filtered>',
			'(0.0,0.0)'::point,
			'((0,0),(0,0),(0,0),(0,0),(0,0))'::polygon,
			'<(0,0),0.0>'::circle, 0, 0, 0, 0,
			200
		)`, tableName)
	_, err := db.ExecContext(ctx, filteredQuery)
	require.NoError(t, err, "Failed to insert filtered test data row")
}

var ExpectedPostgresData = map[string]interface{}{
	"col_bigint":               int64(123456789012345),
	"col_bool":                 true,
	"col_char":                 "c",
	"col_character":            "charac_val",
	"col_character_varying":    "varchar_val",
	"col_date":                 arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_decimal":              testutils.Decimal("123.4500"),
	"col_double_precision":     123.456789,
	"col_float4":               float32(123.45),
	"col_int":                  int32(123),
	"col_int2":                 int32(123),
	"col_integer":              int32(12345),
	"col_interval":             "01:00:00",
	"col_json":                 `{"key": "value"}`,
	"col_jsonb":                `{"key": "value"}`,
	"col_name":                 "test_name",
	"col_numeric":              float64(123.45),
	"col_numeric_wide":         float64(12345678901234567890123456789012345678.12),
	"col_numeric_rounded":      testutils.Decimal("12345700"),
	"col_numeric_tiny":         testutils.Decimal("0.00123"),
	"col_numeric_rounded_wide": float64(1234567890123456789012345678901234567800000),
	"col_real":                 float32(123.45),
	"col_text":                 "sample text",
	"col_timestamp":            arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_timestamptz":          arrow.Timestamp(time.Date(2023, 1, 1, 12, 0, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_uuid":                 "123e4567-e89b-12d3-a456-426614174000",
	"col_varbit":               "101010",
	"col_xml":                  "<tag>value</tag>",
	"col_point":                "(10.5,20.5)",
	"col_polygon":              "((0,0),(10,0),(10,10),(0,10),(0,0))",
	"col_circle":               "<(5,5),3.5>",
	"col_int2_edge":            int32(-32768),
	"col_int4_edge":            int32(-2147483648),
	"col_int8_edge":            int64(-9223372036854775808),
	"col_float8_max":           float64(1.7976931348623157e308),
	"col_float8_tiny":          float64(5e-324),
	"col_float8_negzero":       float64(0),
	"col_float4_max":           float32(3.4028234663852886e38),
	"col_numeric_38":           testutils.Decimal("99999999999999999999999999999999999999"),
	"col_text_empty":           "",
	"col_text_special":         "line1\nline2\ttab \"q\" 's' \\ back 世界🎉",
	"col_text_long":            strings.Repeat("x", 100000),
	"col_date_edge":            arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_ts_edge":              arrow.Timestamp(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_tstz_offset":          arrow.Timestamp(time.Date(2024, 6, 14, 20, 30, 0, 0, time.UTC).UnixMicro()),
	"col_jsonb_nested":         `{"a": [1, null, {"b": "c"}], "d": {"e": null}}`,
	"col_json_nullable":        nil,
	"col_bool_null":            nil,
	"col_null_to_val":          nil,
	"col_val_to_null":          int32(5),
	"col_null_stay":            nil,
	"col_null_bigint":          nil,
	"col_null_numeric":         nil,
	"col_null_double":          nil,
	"col_null_text":            nil,
	"col_null_date":            nil,
	"col_null_ts":              nil,
	"col_null_uuid":            nil,
	"col_val_to_null_text":     "x",
	"col_val_to_null_ts":       arrow.Timestamp(time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_val_to_null_numeric":  testutils.Decimal("2.5000"),
	"col_float_inf":            math.Inf(1),
	"col_float_nan":            math.NaN(),
	"col_time":                 "12:34:56.123456",
	"col_timetz":               "12:34:56.123456+05:30",
	"col_money":                "$1,234.56",
	"col_inet":                 "192.168.1.5/24",
	"col_cidr":                 "192.168.100.128/25",
	"col_macaddr":              "08:00:2b:01:02:03",
	"col_macaddr8":             "08:00:2b:01:02:03:04:05",
	"col_bit":                  "10101010",
	"col_box":                  "(3,4),(1,2)",
	"col_line":                 "{1,2,3}",
	"col_lseg":                 "[(1,2),(3,4)]",
	"col_path":                 "[(1,2),(3,4)]",
	"col_tsvector":             "'a' 'cat' 'fat'",
	"col_tsquery":              "'fat' & 'rat'",
	"col_tsrange":              "[\"2023-01-01 00:00:00\",\"2023-01-02 00:00:00\")",
	"col_pg_lsn":               "16/B374D848",
	"col_enum":                 "happy",
	"col_hstore":               "\"a\"=>\"1\", \"b\"=>\"2\"",
}

// ExpectedFilteredData is what the add and insert filtered rows share, for the decimal filter suites that keep
// them; it leaves out the decimal, double and float columns, where the two rows differ.
var ExpectedFilteredData = map[string]interface{}{
	"col_bigint":            int64(111111111111111),
	"col_bool":              false,
	"col_char":              "x",
	"col_character":         "filtered  ",
	"col_character_varying": "filtered_val",
	"col_date":              arrow.Timestamp(time.Date(2021, 6, 15, 0, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_int":               int32(0),
	"col_int2":              int32(0),
	"col_integer":           int32(0),
	"col_interval":          "00:00:00",
	"col_json":              `{"filtered": true}`,
	"col_jsonb":             `{"filtered": true}`,
	"col_name":              "filtered_name",
	"col_text":              "filtered text",
	"col_timestamp":         arrow.Timestamp(time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_timestamptz":       arrow.Timestamp(time.Date(2021, 6, 15, 10, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_uuid":              "00000000-0000-0000-0000-000000000000",
	"col_varbit":            "000000",
	"col_xml":               "<filtered>value</filtered>",
	"col_point":             "(0,0)",
	"col_polygon":           "((0,0),(0,0),(0,0),(0,0),(0,0))",
	"col_circle":            "<(0,0),0>",
}

var ExpectedUpdatedData = map[string]interface{}{
	"col_bigint":               int64(123456789012340),
	"col_bool":                 false,
	"col_char":                 "d",
	"col_character":            "update_val",
	"col_character_varying":    "updated val",
	"col_date":                 arrow.Timestamp(time.Date(2024, 7, 1, 0, 0, 0, 0, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_decimal":              testutils.Decimal("12345678901234.5678"),
	"col_double_precision":     987.654321,
	"col_float4":               float64(543.21),
	"col_int":                  int64(321),
	"col_int2":                 int32(321),
	"col_integer":              int32(54321),
	"col_interval":             "02:00:00",
	"col_json":                 `{"new": "json"}`,
	"col_jsonb":                `{"new": "jsonb"}`,
	"col_name":                 "updated_name",
	"col_numeric":              float64(321.00),
	"col_numeric_wide":         float64(98765432109876543210987654321098765432.98),
	"col_numeric_rounded":      testutils.Decimal("87654300"),
	"col_numeric_tiny":         testutils.Decimal("0.00456"),
	"col_numeric_rounded_wide": float64(9876543210987654321098765432109876543200000),
	"col_real":                 float32(321.00),
	"col_text":                 "updated text",
	"col_timestamp":            arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_timestamptz":          arrow.Timestamp(time.Date(2024, 7, 1, 15, 30, 0, 573605000, time.UTC).UnixNano() / int64(time.Microsecond)),
	"col_uuid":                 "00000000-0000-0000-0000-000000000000",
	"col_varbit":               "111000",
	"col_xml":                  "<updated>value</updated>",
	"col_point":                "(15.5,25.5)",
	"col_polygon":              "((5,5),(15,5),(15,15),(5,15),(5,5))",
	"col_circle":               "<(10,10),5.5>",
	"includedcolumn":           int32(202),
	"col_int2_edge":            int32(32767),
	"col_int4_edge":            int32(2147483647),
	"col_int8_edge":            int64(9223372036854775807),
	"col_float8_max":           float64(-1.7976931348623157e308),
	"col_float8_tiny":          float64(-5e-324),
	"col_float8_negzero":       float64(0),
	"col_float4_max":           float32(-3.4028234663852886e38),
	"col_numeric_38":           testutils.Decimal("-99999999999999999999999999999999999999"),
	"col_text_empty":           nil,
	"col_text_special":         "",
	"col_text_long":            "short",
	"col_date_edge":            arrow.Timestamp(time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_ts_edge":              arrow.Timestamp(time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro()),
	"col_tstz_offset":          arrow.Timestamp(time.Date(2024, 6, 15, 22, 30, 0, 0, time.UTC).UnixMicro()),
	"col_jsonb_nested":         `{}`,
	"col_json_nullable":        `{}`,
	"col_bool_null":            true,
	"col_null_to_val":          int32(5),
	"col_val_to_null":          nil,
	"col_null_stay":            nil,
	"col_null_bigint":          int64(9223372036854775807),
	"col_null_numeric":         testutils.Decimal("-1.5000"),
	"col_null_double":          float64(1.5),
	"col_null_text":            "",
	"col_null_date":            arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_null_ts":              arrow.Timestamp(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()),
	"col_null_uuid":            "123e4567-e89b-12d3-a456-426614174000",
	"col_val_to_null_text":     nil,
	"col_val_to_null_ts":       nil,
	"col_val_to_null_numeric":  nil,
	"col_float_nan":            math.Inf(1),
	"col_float_inf":            math.Inf(-1),
	"col_time":                 "23:59:59",
	"col_timetz":               "01:02:03-08",
	"col_money":                "-$99.99",
	"col_inet":                 "10.0.0.1",
	"col_cidr":                 "10.1.0.0/16",
	"col_macaddr":              "08:00:2b:ff:fe:01",
	"col_macaddr8":             "08:00:2b:ff:fe:01:02:03",
	"col_bit":                  "01010101",
	"col_box":                  "(5,5),(0,0)",
	"col_line":                 "{4,5,6}",
	"col_lseg":                 "[(5,6),(7,8)]",
	"col_path":                 "((1,1),(2,2),(3,1))",
	"col_tsvector":             "'mat' 'on' 'sat'",
	"col_tsquery":              "'cat' | 'dog'",
	"col_tsrange":              "(\"2024-01-01 00:00:00\",\"2024-06-01 00:00:00\"]",
	"col_pg_lsn":               "0/16B3748",
	"col_enum":                 "sad",
	"col_hstore":               "\"c\"=>\"3\"",
}

// ExpectedCDCUpdatedData is the CDC update's row: "update" leaves col_toast unchanged, so Postgres
// leaves it out of the change and OLake writes its placeholder (preserve_toast_values is off).
var ExpectedCDCUpdatedData = func() map[string]interface{} {
	data := maps.Clone(ExpectedUpdatedData)
	data["col_toast"] = "__olake_unavailable_value__"
	return data
}()

var PostgresToDestinationSchema = map[string]string{
	"col_bigint":               "bigint",
	"col_bigserial":            "bigserial",
	"col_bool":                 "boolean",
	"col_char":                 "char",
	"col_character":            "character",
	"col_character_varying":    "varchar",
	"col_date":                 "date",
	"col_cursor_decimal":       "numeric(20,4)",
	"col_decimal":              "numeric(18,4)",
	"col_double_precision":     "double precision",
	"col_float4":               "real",
	"col_int":                  "int",
	"col_int2":                 "smallint",
	"col_integer":              "integer",
	"col_interval":             "interval",
	"col_json":                 "json",
	"col_jsonb":                "jsonb",
	"col_name":                 "name",
	"col_numeric":              "double",
	"col_numeric_wide":         "numeric(40,2)",
	"col_numeric_rounded":      "numeric(10,-2)",
	"col_numeric_tiny":         "numeric(3,5)",
	"col_numeric_rounded_wide": "numeric(38,-5)",
	"col_real":                 "real",
	"col_text":                 "text",
	"col_timestamp":            "timestamp",
	"col_timestamptz":          "timestamptz",
	"col_uuid":                 "uuid",
	"col_varbit":               "varbit",
	"col_xml":                  "xml",
	"col_point":                "point",
	"col_polygon":              "polygon",
	"col_circle":               "circle",
	"col_int2_edge":            "smallint",
	"col_int4_edge":            "integer",
	"col_int8_edge":            "bigint",
	"col_float8_max":           "double precision",
	"col_float8_tiny":          "double precision",
	"col_float8_negzero":       "double precision",
	"col_float4_max":           "real",
	"col_numeric_38":           "numeric(38,0)",
	"col_text_empty":           "text",
	"col_text_special":         "text",
	"col_text_long":            "text",
	"col_date_edge":            "date",
	"col_ts_edge":              "timestamp",
	"col_tstz_offset":          "timestamptz",
	"col_jsonb_nested":         "jsonb",
	"col_json_nullable":        "json",
	"col_bool_null":            "boolean",
	"col_null_to_val":          "int",
	"col_val_to_null":          "int",
	"col_null_stay":            "int",
	"col_null_bigint":          "bigint",
	"col_null_numeric":         "numeric(18,4)",
	"col_null_double":          "double precision",
	"col_null_text":            "text",
	"col_null_date":            "date",
	"col_null_ts":              "timestamp",
	"col_null_uuid":            "uuid",
	"col_val_to_null_text":     "text",
	"col_val_to_null_ts":       "timestamp",
	"col_val_to_null_numeric":  "numeric(18,4)",
	"col_float_nan":            "double precision",
	"col_float_inf":            "double precision",
	"col_time":                 "time",
	"col_timetz":               "timetz",
	"col_money":                "money",
	"col_inet":                 "inet",
	"col_cidr":                 "cidr",
	"col_macaddr":              "macaddr",
	"col_macaddr8":             "macaddr8",
	"col_bit":                  "bit",
	"col_box":                  "box",
	"col_line":                 "line",
	"col_lseg":                 "lseg",
	"col_path":                 "path",
	"col_tsvector":             "tsvector",
	"col_tsquery":              "tsquery",
	"col_tsrange":              "tsrange",
	"col_pg_lsn":               "pg_lsn",
	"col_enum":                 "olake_mood",
	"col_hstore":               "hstore",
}

var UpdatedPostgresToDestinationSchema = map[string]string{
	"col_bigint":               "bigint",
	"col_bigserial":            "bigserial",
	"col_bool":                 "boolean",
	"col_char":                 "char",
	"col_character":            "character",
	"col_character_varying":    "varchar",
	"col_date":                 "date",
	"col_cursor_decimal":       "numeric(20,4)",
	"col_decimal":              "numeric(20,4)",
	"col_double_precision":     "double precision",
	"col_float4":               "double",
	"col_int":                  "bigint",
	"col_int2":                 "smallint",
	"col_integer":              "integer",
	"col_interval":             "interval",
	"col_json":                 "json",
	"col_jsonb":                "jsonb",
	"col_name":                 "name",
	"col_numeric":              "double",
	"col_numeric_wide":         "numeric(40,2)",
	"col_numeric_rounded":      "numeric(10,-2)",
	"col_numeric_tiny":         "numeric(3,5)",
	"col_numeric_rounded_wide": "numeric(38,-5)",
	"col_real":                 "real",
	"col_text":                 "text",
	"col_timestamp":            "timestamp",
	"col_timestamptz":          "timestamptz",
	"col_uuid":                 "uuid",
	"col_varbit":               "varbit",
	"col_xml":                  "xml",
	"col_point":                "point",
	"col_polygon":              "polygon",
	"col_circle":               "circle",
	"includedcolumn":           "integer",
	"col_int2_edge":            "smallint",
	"col_int4_edge":            "integer",
	"col_int8_edge":            "bigint",
	"col_float8_max":           "double precision",
	"col_float8_tiny":          "double precision",
	"col_float8_negzero":       "double precision",
	"col_float4_max":           "real",
	"col_numeric_38":           "numeric(38,0)",
	"col_text_empty":           "text",
	"col_text_special":         "text",
	"col_text_long":            "text",
	"col_date_edge":            "date",
	"col_ts_edge":              "timestamp",
	"col_tstz_offset":          "timestamptz",
	"col_jsonb_nested":         "jsonb",
	"col_json_nullable":        "json",
	"col_bool_null":            "boolean",
	"col_null_to_val":          "int",
	"col_val_to_null":          "int",
	"col_null_stay":            "int",
	"col_null_bigint":          "bigint",
	"col_null_numeric":         "numeric(18,4)",
	"col_null_double":          "double precision",
	"col_null_text":            "text",
	"col_null_date":            "date",
	"col_null_ts":              "timestamp",
	"col_null_uuid":            "uuid",
	"col_val_to_null_text":     "text",
	"col_val_to_null_ts":       "timestamp",
	"col_val_to_null_numeric":  "numeric(18,4)",
	"col_float_nan":            "double precision",
	"col_float_inf":            "double precision",
	"col_time":                 "time",
	"col_timetz":               "timetz",
	"col_money":                "money",
	"col_inet":                 "inet",
	"col_cidr":                 "cidr",
	"col_macaddr":              "macaddr",
	"col_macaddr8":             "macaddr8",
	"col_bit":                  "bit",
	"col_box":                  "box",
	"col_line":                 "line",
	"col_lseg":                 "lseg",
	"col_path":                 "path",
	"col_tsvector":             "tsvector",
	"col_tsquery":              "tsquery",
	"col_tsrange":              "tsrange",
	"col_pg_lsn":               "pg_lsn",
	"col_enum":                 "olake_mood",
	"col_hstore":               "hstore",
}

var ExpectedPostgresDefaultCDCColumnsSchema = map[string]string{
	"_cdc_timestamp": "timestamp",
	"_cdc_lsn":       "string",
}

// PostgresTypeMapping maps the source types PostgresToDestinationSchema declare to the type they land as in
// the destination. A declared type missing here fails the suite with "No mapping defined".
var PostgresTypeMapping = map[string]string{
	"bigint":           "bigint",
	"bigserial":        "bigint",
	"boolean":          "boolean",
	"char":             "string",
	"character":        "string",
	"circle":           "string",
	"date":             "timestamp",
	"double":           "double",
	"double precision": "double",
	"int":              "int",
	"integer":          "int",
	"interval":         "string",
	"json":             "string",
	"jsonb":            "string",
	"name":             "string",
	"numeric(18,4)":    "decimal(18,4)",
	"numeric(38,0)":    "decimal(38,0)",
	"numeric(20,4)":    "decimal(20,4)",
	"numeric(40,2)":    "double",
	"numeric(10,-2)":   "decimal(12,0)",
	"numeric(3,5)":     "decimal(5,5)",
	"numeric(38,-5)":   "double",
	"point":            "string",
	"polygon":          "string",
	"real":             "float",
	"smallint":         "int",
	"text":             "string",
	"timestamp":        "timestamp",
	"timestamptz":      "timestamp",
	"uuid":             "string",
	"varbit":           "string",
	"varchar":          "string",
	"xml":              "string",
	"time":             "string",
	"timetz":           "string",
	"money":            "string",
	"inet":             "string",
	"cidr":             "string",
	"macaddr":          "string",
	"macaddr8":         "string",
	"bit":              "string",
	"box":              "string",
	"line":             "string",
	"lseg":             "string",
	"path":             "string",
	"tsvector":         "string",
	"tsquery":          "string",
	"tsrange":          "string",
	"pg_lsn":           "string",
	"olake_mood":       "string",
	"hstore":           "string",
}

// multiTableSource gives the multi-table CDC suite its tables in the suite's database and reads the
// LSN out of olake's state and the replication slot's acknowledged position.
var multiTableSource = &integration.MultiTableSource{
	Exec: func(ctx context.Context, t *testing.T, conf *testutils.TestConfig, statements ...string) {
		t.Helper()
		db := connectSource(ctx, t, conf)
		defer func() { require.NoError(t, db.Close(), "failed to close postgres connection") }()
		for _, statement := range statements {
			_, err := db.ExecContext(ctx, statement)
			require.NoError(t, err, "failed to execute %s", statement)
		}
	},
	Rows: func(ctx context.Context, t *testing.T, conf *testutils.TestConfig, table string) map[string]string {
		t.Helper()
		db := connectSource(ctx, t, conf)
		defer func() { require.NoError(t, db.Close(), "failed to close postgres connection") }()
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
	AckedPosition: func(ctx context.Context, t *testing.T, conf *testutils.TestConfig) (string, bool) {
		t.Helper()
		db := connectSource(ctx, t, conf)
		defer func() { require.NoError(t, db.Close(), "failed to close postgres connection") }()
		var slot struct {
			LSN    string `db:"lsn"`
			Active bool   `db:"active"`
		}
		slotName := conf.SourceBaseConfig.Sub("update_method").String("replication_slot")
		require.NoError(t, db.GetContext(ctx, &slot,
			"SELECT confirmed_flush_lsn::text AS lsn, active FROM pg_replication_slots WHERE slot_name = $1", slotName),
			"failed to read replication slot %s", slotName)
		return slot.LSN, slot.Active
	},
	// SavedPosition reads the LSN, the whole of the Postgres global state (waljs.WALState in
	// drivers/postgres/internal/waljs).
	SavedPosition: func(t *testing.T, globalState json.RawMessage) string {
		t.Helper()
		var global struct {
			LSN string `json:"lsn"`
		}
		require.NoError(t, json.Unmarshal(globalState, &global), "failed to parse the postgres global state %s", globalState)
		require.NotEmpty(t, global.LSN, "the postgres global state has no lsn: %s", globalState)
		return global.LSN
	},
	RetryCountKey: "retry_count",
}
