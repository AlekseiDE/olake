package testutils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils/constants"
)

// TODO: check every known bug below. Each one is described here only, and is marked with "// KNOWN BUG:" at each
// place a suite skips it or does not check it; grep -rn "KNOWN BUG:" . lists them.
// Each may be a product bug that gives users inconsistent data type mapping, wrong partition values or wrong data.
// Once the product is fixed, remove the skips its ID marks and its entry here, so the tests cover the case again.
//
// KNOWN BUG: with normalization off, FlattenAndCleanData copies each partition column into the
// record even when its value is nil (destination/iceberg/iceberg.go:400), and the legacy writer's toProtoFieldValue
// (destination/iceberg/legacy-writer/writer.go:276) cannot convert nil: a NULL int (or long, double) partition value
// fails the sync ("failed to reformat rawValue[<nil>] ... as int32 value", retried until it gives up), and a NULL
// string one is written as the text "<nil>". The arrow writer and Parquet are correct. Skipped with ArrowOnly.
//
// KNOWN BUG: the arrow writer treats the zero time, 0001-01-01T00:00:00Z, as NULL: identityTransform,
// timeTransform and bucketTransform return NULL for it (destination/iceberg/arrow-writer/transforms.go:127, :163 and
// :211), because ReformatDate turns a nil value into the zero time. A real 0001-01-01 value then lands in the NULL
// partition, where Iceberg's transform gives another one (day -719162, bucket[4] 0), and under identity the column
// reads back as NULL. The legacy writer and Parquet are correct. Skipped by leaving the column out of the regexes.
//
// KNOWN BUG: the arrow writer's day and hour transforms compute v.Sub(epoch)
// (destination/iceberg/arrow-writer/transforms.go:177 and :180), and a time.Duration holds only about 292 years, so a
// date after 2262 (or before 1677) lands in a capped partition: 9999-12-31 gives day 106751, where Iceberg gives
// 2932896. The legacy writer and Parquet are correct. Skipped by leaving the column out of the regexes.
//
// KNOWN BUG: the Java writer has no "void" case and builds an identity field instead (IcebergUtil.java,
// "Unknown transform: void. Using identity transform instead."), on both writers, and the arrow writer writes NULL as
// its partition value. So the spec check expects identity for void, and a void column reads back as NULL on the arrow
// writer, so no row checks its value. Expect "void" in
// the spec check once the writer builds it with alwaysNull.
//
// KNOWN BUG: with normalization off the S3 XML source keeps one row per file and loses records: it clears
// row_identifier (drivers/s3/internal/backfill.go:244), and the parser keeps only the last of same-named sibling
// elements (drivers/s3/internal/pkg/parser/xml.go, parseXMLElement). A file with two <order> records gives one row that
// holds only the second. The XML variant of the normalization off suite is skipped.
//
// KNOWN BUG: a filter on a timestamp column with a null value is inverted: ParseFilterValue
// (utils/typeutils/reformat.go:110) turns null into the zero time through ReformatDate, so the in-memory filter of
// CDC, incremental and S3/Kafka syncs compares against 0001-01-01: "!= null" drops a real 0001-01-01 row and keeps a
// NULL row, "= null" does the opposite. TestParseFilterValue expects the zero time. No suite filters on null.
//
// KNOWN BUG: a filter on a Kafka JSON timestamp field gives different rows on Iceberg and Parquet: the Iceberg writer
// filters the raw record (destination/iceberg/iceberg.go:422), where the value is still a string, and Compare falls
// back to text (utils/typeutils/compare.go:104): "2026-03-22T14:30:00Z" against the filter time printed as
// "2026-03-22 14:30:00 +0000 UTC". At the 11th character "T" sorts after the space, so a value on the same day as the
// filter value always compares as greater: "=" keeps no row, and ">" or ">=" keeps every value of that day (">" a
// 06:00 value against a 12:00 bound), while "<" and "<=" drop them. Parquet reformats the record first
// (destination/parquet/parquet.go:630) and compares times. Real sync: "=" gave no row on Iceberg and 2 on Parquet,
// ">" gave 3 on Iceberg and 2 on Parquet. No suite filters on a Kafka timestamp value on the same day as its bound.
//
// KNOWN BUG: a Kafka Avro map with one entry loses its key: ExtractAvroValue (utils/typeutils/avro.go:31) unwraps every
// one-key map as if it were a union, so {"k":"v"} lands as "v", typed string. ExpectedKafkaAvroData expects "v".
//
// KNOWN BUG: Kafka Avro discover takes types from sampled values, not from the Avro schema (TODO in
// drivers/kafka/internal/kafka.go:194), so a ["null","int"] field holding a value is discovered as not nullable
// (["integer_small"]) and a field that is always null as ["null"]. The Avro discover templates expect it.
//
// KNOWN BUG: a Kafka Avro decimal loses precision: ExtractAvroValue (utils/typeutils/avro.go:26) turns the *big.Rat of
// the decimal logical type into a float64, so a decimal(20,4) such as 12345678901234.5678 keeps only about 16
// significant digits and lands as a double. ExpectedKafkaAvroData expects the rounded double.
//
// KNOWN BUG: MySQL FLOAT loses precision in backfill: the server sends FLOAT as six-digit text, so 3.402823466e38 lands
// as 3.40282e38, while CDC reads the binlog value 3.4028235e38. The MySQL suites seed 3.4e38 so both agree.
//
// KNOWN BUG: MySQL JSON differs between backfill ({"key": "value"}) and CDC ({"key":"value"}, go-mysql json.Marshal):
// the column is a string with no reformatting (drivers/mysql/internal/datatype_conversion.go:71). No suite has a JSON
// column.
//
// KNOWN BUG: MySQL TIME(6) with a zero fraction differs between backfill (-838:59:59.000000) and CDC (-838:59:59):
// go-mysql prints the fraction only when it is not zero. The MySQL suites use only non-zero fractions.
//
// KNOWN BUG: Postgres bytea differs between backfill and CDC, and backfill corrupts it: backfill reads the raw bytes
// into a string, so bytes that are not valid UTF-8 (0x89, 0xff) become U+FFFD, while CDC writes the text form
// (\x89504e47ff). The column is a string (drivers/postgres/internal/datatype_conversion.go:44). No suite has bytea.
//
// KNOWN BUG: Postgres arrays differ between backfill ({1,2,3}) and CDC (["{1,2,3}"], one string inside an array). No
// suite has an array column.
//
// KNOWN BUG: the legacy writer fails on string values that are not valid UTF-8 (Postgres bytea, Oracle RAW and BLOB,
// MSSQL geometry and geography): it sends them as proto strings (destination/iceberg/legacy-writer/writer.go:343), and
// the sync fails with "grpc: error while marshaling ... invalid UTF-8", retried until it gives up. Only MySQL maps
// binary columns to the binary type. No suite has such a value: the Oracle suites hold text in RAW and BLOB.
//
// KNOWN BUG: the Kafka _cdc_timestamp column is inconsistent between normalization on and off. The Kafka driver does
// not register the CDC-timestamp column (supportsCdcColumn returns false for Kafka, drivers/abstract/abstract.go:496),
// yet the CDC path still sets its value on every record (drivers/abstract/cdc.go:152). With normalization off the raw
// Iceberg table has no _cdc_timestamp column (types/type_schema.go ToIceberg keeps only registered olake columns), so
// the value is dropped; with normalization on the Kafka tables still carry it (ExpectedKafkaDefaultCDCColumnsSchema).
// So the column is present with normalization on and absent with it off. The kafka normalization off suite leaves
// _cdc_timestamp out of kafkaNormalizationOffCDCColumnsSchema.
//
// KNOWN BUG: Oracle NUMBER(p,0) with p above 18 fails the sync: the driver maps every NUMBER(p,0) with p above 9 to
// int64 (drivers/oracle/internal/datatype_conversion.go:60 and :91), and ParseInt rejects a wider value ("failed to
// change string 99999999999999999999999999999999999999 to int64", retried until it gives up). The Oracle suites cap
// col_number_38_int at 18 digits.
//
// KNOWN BUG: an Oracle BINARY_DOUBLE incremental cursor loses rows: go-ora binds the float64 cursor as a NUMBER and
// encodes large exponents wrong (1.7976931348623157e308 arrives as about 1.8e52), so the next sync reads the old rows
// again, hits "cursor(s) mismatch" (drivers/abstract/incremental.go:132), returns without error and reads 0 records: a
// new row with a higher cursor value (2e200 after rows at 1e200) is never synced. DB2 binds a native double and reads
// it. The Oracle suites use COL_CURSOR:COL_SMALLINT as the cursor.
//
// KNOWN BUG: an Oracle BFILE column lands as {"Valid":true}: go-ora reports the type as OCIFileLocator, which the type
// map does not know, so the value is marshaled as JSON with only its Valid field, and the directory and file name are
// lost. No suite has a BFILE column.
//
// KNOWN BUG: MongoDB NaN, +Infinity and -Infinity land as NULL and are discovered as ["null"]
// (drivers/mongodb/internal/mon.go:31, on purpose, because encoding/json cannot write them), while Postgres keeps NaN.
// The MongoDB suites expect NULL.
//
// KNOWN BUG: MongoDB Binary lands as hex text (BinData "binary" as "62696e617279"), typed string
// (drivers/mongodb/internal/mon.go:387), while MySQL binary columns use the binary type. The MongoDB suites expect the
// hex text.
//
// KNOWN BUG: with normalization off, a float column holding Infinity or NaN fails the sync: FlattenAndCleanData
// json.Marshals the whole raw row (destination/iceberg/iceberg.go:385), and encoding/json cannot marshal +Inf, -Inf
// or NaN ("json: unsupported value: +Inf"), so the writer close fails and the sync retries until it gives up. The
// normalized path writes each column through arrow/proto and is correct. The Postgres normalization off suite leaves
// col_float_nan and col_float_inf out with ExcludedColumns.
//
// KNOWN BUG: with update_type pos, the arrow writer leaves the old row in place when an update moves it to another
// partition: its position delete files carry no lower and upper bounds on file_path and pos (the legacy writer's do),
// so Iceberg scopes the delete to its own partition, the new one, and never applies it to the old data file. The table
// then holds the old "r" or "u" row and the new "u" row for one key. The legacy writer and dv are correct. The duplicate
// check (VerifyIcebergNoDuplicates) counts only the step's _op_type, so it does not see the old row.
//
// KNOWN BUG: the Parquet writer collapses an empty-string partition value into nothing, so the partition column
// vanishes from the folder path. getPartitionedFilePath (destination/parquet/parquet.go) returns the default
// placeholder for a NULL value, but for "" it returns fmt.Sprintf("%v", "") = "", which filepath.Join drops. A row
// with col="" and a row with col absent then land in the same folder, and the folder no longer encodes that column,
// so the partition-folder check fails. Iceberg stores "" as a distinct partition value and is correct. Surfaces on
// the Postgres normalization off update, which sets col_null_text to "": col_null_text is left out of that suite's
// Parquet regex (kept in its Iceberg regex). The product fix is to fall back to the default when the segment is empty.
//
// KNOWN BUG: a filter with "!=" on a non-null value treats a NULL row differently in the full load and in CDC: the
// full load puts the filter into SQL (pkg/jdbc/jdbc.go, SQLFilter), where NULL != 5 is unknown and the row is dropped,
// while CDC and incremental use the in-memory filter (utils/typeutils/filter.go:116), where nil != 5 is true and the
// row is kept. With "n != 5", a NULL row synced by the full load is missing and one synced by CDC is present.
//
// The unit tests found the bugs below. A unit test that meets one is marked; the others leave the case out.
//
// KNOWN BUG: the arrow writer's day and hour transforms round a time before 1970 up, where Iceberg rounds down, so the
// row lands one partition late and a query for its date skips its file
// (destination/iceberg/arrow-writer/transforms.go:177 and :180).
//
// KNOWN BUG: the arrow writer groups rows by partition path, and timestamps that differ below the second, or a NULL and
// the text "null", have the same path, so they share a file and its partition value (getRecordPartition,
// destination/iceberg/arrow-writer/writer.go:139).
//
// KNOWN BUG: a destination config that fails to load stays set, so a second call would return a writer instead of the
// error: Iceberg's would have no server (destination/iceberg/iceberg.go:695) and Parquet's would use that config
// (destination/parquet/parquet.go:823). No user can hit it: every command exits at the first failure.
//
// KNOWN BUG: the Parquet S3 copy leaves a + in the source key as it is, and S3 reportedly reads it as a space, so
// committing such a partition value may fail (Store.Copy, destination/parquet/s3/s3.go:194). MinIO keeps the +, so the
// unit test passes.
//
// KNOWN BUG: after S3 throttles a batch delete, the Parquet writer goes to single deletes without a pause: a
// BatchError's OrigErr is a list, which errors.As does not look into (Store.IsRateLimitError,
// destination/parquet/s3/s3.go:232).
//
// KNOWN BUG: the writer pool's thread count falls only when a Close commits, so a failed NewWriter or an aborted Close
// stays counted as running (WriterPool.NewWriter, destination/writers.go:177).
//
// KNOWN BUG: a chunk_column that holds NULLs loses rows. DB2 (drivers/db2/internal/backfill.go:104) and MySQL
// (drivers/mysql/internal/backfill.go:137) never read the rows where it is NULL, and SQL Server syncs no row of the
// table (drivers/mssql/internal/backfill.go:183).
//
// KNOWN BUG: a comma in a text key splits it, because chunk bounds join a key's parts with commas. The split can then
// go on forever on DB2 (drivers/db2/internal/backfill.go:129), MySQL (drivers/mysql/internal/backfill.go:246) and SQL
// Server (drivers/mssql/internal/backfill.go:210), and the chunks fail or repeat rows, as they do for leading spaces,
// which are trimmed (buildLexicographicChunkCondition, pkg/jdbc/jdbc.go:271; for DB2, DB2PKChunkScanQuery, :1856).
//
// KNOWN BUG: a failed query for the next chunk bound passes for the end of the table, so the rest of the table becomes
// one chunk and the error is lost: DB2 (drivers/db2/internal/backfill.go:140), SQL Server
// (drivers/mssql/internal/backfill.go:224 and :272) and MySQL (drivers/mysql/internal/backfill.go:258).
//
// KNOWN BUG: chunk scans quote every bound as plain text, but SQL Server needs N'...' for nvarchar, and MySQL needs \
// escaped and a BIT as a number. Such keys lose rows, repeat them or fail the sync (buildLexicographicChunkCondition,
// pkg/jdbc/jdbc.go:260).
//
// KNOWN BUG: a DB2 key of type date, time, timestamp or bit data fails the sync, as does a text key with a quote in it
// (DB2PKChunkScanQuery, pkg/jdbc/jdbc.go:1856).
//
// KNOWN BUG: SQL Server's row estimate adds the rows up once per allocation unit, so a table with a varchar(max) column
// counts each row twice (MSSQLTableRowStatsQuery, pkg/jdbc/jdbc.go:1134).
//
// KNOWN BUG: Reader.Capture returns from a failed scan without closing its rows (pkg/jdbc/reader.go:50). No user can
// hit it: every caller rolls its transaction back, which closes them.
//
// KNOWN BUG: after a record fails, MapScanConcurrent still scans every remaining row of the chunk
// (pkg/jdbc/reader.go:173).
//
// KNOWN BUG: DB2 setup hangs past its 30 s limit on a server that never answers, such as ssl against a plain port,
// because go_ibm_db's connect ignores the context (DB2.Setup, drivers/db2/internal/db2.go:77).
//
// KNOWN BUG: DB2 VARCHAR, GRAPHIC and CLOB values lose their own leading and trailing spaces, not only CHAR padding
// (buildResolvedConverters, drivers/db2/internal/readbatch.go:297).
//
// KNOWN BUG: a schema registry outage loses Kafka messages: a failed schema fetch counts as a message that does not
// parse, so the sync skips the message and commits past it (processKafkaMessages, drivers/kafka/internal/cdc.go:384).
//
// KNOWN BUG: a Kafka sync can end as if done after another sync took over its consumer group: the rejoin overwrites
// nonRetryableExit, so its rows land twice and the group's offset moves back (CreateReader, pkg/kafka/reader.go:316).
//
// KNOWN BUG: Kafka Avro keys and values whose schema is a primitive such as "string" are never decoded, because that
// schema is not a JSON object (NormalizeAvroSchema, utils/typeutils/avro.go:52).
//
// KNOWN BUG: MongoDB's timestamp strategy can read a document twice, because the chunk before the last one ends a
// second after the last one starts (timestampStrategy, drivers/mongodb/internal/backfill.go:294).
//
// KNOWN BUG: a MongoDB chunk bound that is a date, bool, binData or object turns into text, so its chunk can read _ids
// that other chunks read too, and a chunk from an ObjectID to a date or bool fails the backfill (reformatID,
// drivers/mongodb/internal/backfill.go:752).
//
// KNOWN BUG: a MongoDB client whose ping fails is never disconnected, so its pool and monitor goroutines run until the
// process ends (Mongo.Setup, drivers/mongodb/internal/mon.go:177). No user can hit it: every command exits when Setup
// fails.
//
// KNOWN BUG: a SQL Server key of type datetimeoffset, rowversion or hierarchyid fails the scan. A binary key puts
// nearly all rows in one or two chunks, though each is read once, and its split never ends when sampling finds too few
// keys (drivers/mssql/internal/backfill.go:210). As part of a composite key it repeats rows or fails the sync
// (normalizeBoundaryValue, drivers/mssql/internal/backfill.go:448).
//
// KNOWN BUG: a SQL Server that uses the certificate it generated for itself can be out of reach over ssl: Go refuses
// the negative serial number such a certificate can have, unless GODEBUG holds x509negativeserial=1 (buildURI,
// drivers/mssql/internal/config.go:152). TestMSSQLSetup sets it.
//
// KNOWN BUG: the SQL Server ssl modes verify-ca and verify-full pass validation and then connect unencrypted, without a
// warning (buildURI, drivers/mssql/internal/config.go:155).
//
// KNOWN BUG: SQL Server time values lose their fractional seconds: 03:04:05.1234567 lands as 03:04:05
// (dataTypeConverter, drivers/mssql/internal/mssql.go:353).
//
// KNOWN BUG: on a SQL Server that captures no table, and so has no cdc_jobs table, the capture job check says
// "unavailable" instead of "no capture job" (checkCaptureJob, drivers/mssql/internal/prerequisites.go:90).
// TestMSSQLPrerequisites keeps a table captured.
//
// KNOWN BUG: MySQL string keys that mostly share a prefix keep doubling the split query, up to 49,152 subselects and
// 2.4 GB on the server for a table of 60 rows (splitEvenlyForString, drivers/mysql/internal/backfill.go:385).
//
// KNOWN BUG: MySQL CDC drops the changes in a TransactionPayloadEvent (binlog_transaction_compression=ON,
// drivers/mysql/internal/binlog/binlog.go:251), in a PARTIAL_UPDATE_ROWS_EVENT (binlog_row_value_options=PARTIAL_JSON)
// and in MariaDB's compressed rows events (FilterRowsEvent, drivers/mysql/internal/binlog/filter.go:73).
//
// KNOWN BUG: MySQL CDC does not decode gbk, sjis, utf32 and the other charsets mysqlStringDecoders lacks, while the
// server sends them to the backfill as UTF-8 (drivers/mysql/internal/binlog/filter.go:464).
//
// KNOWN BUG: a MySQL BIT column wider than 8 bits arrives as more than one byte and fails the backfill (ReformatInt32,
// utils/typeutils/reformat.go:441).
//
// KNOWN BUG: an Oracle index-organized table fails the backfill. Oracle does not compare its logical rowids with ROWID
// strings, so the split fails, or the chunk scan does with ORA-01410 (Oracle.ChunkIterator,
// drivers/oracle/internal/backfill.go:50). TestOracleGetOrSplitChunks expects the failure.
//
// KNOWN BUG: a Postgres chunk_column on an empty table fails the backfill: the only chunk has no bounds, so its scan
// query ends in a bare WHERE (splitTableIntoChunks, drivers/postgres/internal/backfill.go:192).
//
// KNOWN BUG: a Postgres chunk_column of a text or timestamp type fails the backfill, because the split and the chunk
// scan put its values in the query unquoted (nextChunkEnd, drivers/postgres/internal/backfill.go:215).
//
// KNOWN BUG: a Postgres host name that only the SSH bastion resolves fails, because pgx looks the host up locally
// before it dials (Postgres.Setup, drivers/postgres/internal/postgres.go:123). The product fix is to set LookupFunc
// too.
//
// KNOWN BUG: the Postgres CDC byte count adds 2 bytes for each zero digit group that Postgres strips, as in 10000 or
// 0.00001 (NumericBinaryBytes, drivers/postgres/internal/waljs/bytes.go:30).
//
// KNOWN BUG: Postgres CDC takes a connection lost partway through a transaction for the end of the stream. It commits
// the rows read so far, and the next sync reads the whole transaction again, so they land twice (StreamChanges,
// drivers/postgres/internal/waljs/pgoutput.go:75).
//
// KNOWN BUG: an S3 CSV file whose skip_rows lines are wider or narrower than its header fails, because csv.Reader pins
// the field count to the first skipped row (drivers/s3/internal/pkg/parser/csv.go:52 and :114).
//
// KNOWN BUG: an S3 CSV read error that persists, such as a dropped connection, loops forever instead of failing the
// sync (CSVParser.StreamRecords, drivers/s3/internal/pkg/parser/csv.go:175).
//
// KNOWN BUG: a malformed S3 JSON line or array element loops forever instead of being skipped, because json.Decoder
// returns the same error on every call (JSONParser.StreamRecords, drivers/s3/internal/pkg/parser/json.go:98 and :133).
//
// KNOWN BUG: the S3 path_prefix "data" also lists "database/x.csv", as a stream named "base", because the prefix lacks
// a trailing slash (S3.GetStreamNames, drivers/s3/internal/s3.go:124).
//
// KNOWN BUG: discover and sync without --config fail on an unreadable file named "not-set", the flag's default, instead
// of with "--config not passed" (protocol/discover.go:48 and protocol/sync.go:39).
//
// KNOWN BUG: a stream state key that is not a string would end the walk over the keys and silently leave out the ones
// after it (StreamState.MarshalJSON, types/state.go:309). No user can hit it: the product stores only string keys.
//
// KNOWN BUG: ConcurrentC returns an iterator's error without waiting for the executions it already scheduled, so they
// run on (utils/concurrent.go:99). No user can hit it: no product code calls ConcurrentC.
//
// KNOWN BUG: logger.Error, Warn, Info, Debug and Fatal format only the first of several values: Error("x: %s", err)
// logs "x: %s%!(EXTRA ...)" (utils/logger/logger.go:58).
//
// KNOWN BUG: SizeOf adds the -1 of an element it cannot size to the header, so a nil interface counts 15 bytes and an
// unsupported element is not -1 (utils/memory.go:136). No user can hit it: no product code calls SizeOf.

const (
	SyncTimeout = 10 * time.Minute

	KeepTestDataEnvVar = "OLAKE_TEST_KEEP_DATA"
)

// ExecuteQueryFn drives the driver's source: the suites call it with an operation name, and the
// driver's own implementation knows what that means for its source. A source-wide operation (such
// as "drop-all") runs once; a table operation (such as "create" or "add") runs on every table in
// cfg.Tables, in key order (see TableKeys), named with cfg.TableName(tableKey). A driver that needs
// more of a table (MySQL's PrimaryKey) reads cfg.Tables[tableKey].
type ExecuteQueryFn func(ctx context.Context, t *testing.T, cfg *TestConfig, operation string)

// TableSpec is one source table of a suite: its key, the data a verify expects of it, and its
// stream settings. The suites hold them in TestConfig.Tables, keyed by table key.
type TableSpec struct {
	// TableKey is the table's part of its name (see TestConfig.TableName): lowercase letters, digits
	// and underscores. The integration handler's TableSpecs() fills it from the key of the Tables map
	// on every spec it returns; the entry stored in Tables keeps the zero value. Do not set it.
	//
	// Shared harness code never names a table by key: it runs on every table in Tables. Driver tests
	// that mean their default table use their <driver>DefaultTableKey constant.
	TableKey string
	// ExpectedRowsByOperation holds, for each source operation (the names ExecuteQuery takes: "add", "insert",
	// "update", ...), the rows the sync run after that operation writes, as ExpectedRows: one entry per source row,
	// keyed by its RowKey value. A verify requires the destination rows of its op type to be exactly the rows its
	// step expects, built from these entries. Build them from a base row with RowsOf and overrides. Every operation
	// a sync step verifies needs an entry; only a delete step may have none.
	ExpectedRowsByOperation map[Operation]ExpectedRows
	// RowKey names the column whose value keys a row: a unique source column the updates do not rewrite (a row
	// number, an id, or _olake_id where the source has neither).
	RowKey                           string
	DestinationDataTypeSchema        map[string]string
	UpdatedDestinationDataTypeSchema map[string]string
	// ExpectSkipped says the sync must skip the table's stream: its filter is one the sync refuses before it reads
	// anything (protocol/sync.go: a text filter that does not parse, more than 2 conditions, an empty column, a column
	// missing from the schema or of type null, a value the column's type does not take). The sync still exits 0 and
	// syncs the other tables. Every step then verifies that the table is not in the destination: no Iceberg table and
	// no Parquet data file, instead of its rows. Such a table names no ExpectedRowsByOperation.
	ExpectSkipped bool
	// StreamSettings are this table's stream settings: what the catalog selects the table with, the
	// cursor its incremental syncs read, and what the verify expects of it. An empty field means "none".
	StreamSettings
}

// TestConfig holds the configuration for a single test suite run per driver
type TestConfig struct {
	Driver     string
	DataFormat string

	// Suite is the unique identifier for the test suite running.
	// This is used to isolate test data and resources for concurrent test runs.
	Suite string

	// ImagePlatform overrides the platform the driver image runs under, for images that exist
	// only for amd64 and run emulated elsewhere.
	ImagePlatform string

	// ContainerEnv holds KEY=VALUE pairs set in every olake container this config runs.
	ContainerEnv []string

	// DriverVersion identifies the driver revision to run the test against.
	// It can be a released version or a commit ID. Defaults to the local codebase.
	DriverVersion string

	// OlakeRootPath is the repo the tests run from, the directory `make docker.<driver>.build`
	// runs in and the committed fixtures are read from. Resolved by setupWorkingDir.
	OlakeRootPath string

	// TestWorkingDir is this config's private /tmp working dir, the folder where we run olake
	// commands and expect the generated files. Every file the suite reads or writes lives in it and
	// is addressed by name through GetFilePath, so there is no path to keep a field for.
	TestWorkingDir string

	// SeedExcludedColumns names the columns this suite must leave out of its seed data entirely --
	// columns the binary under test cannot sync at any price. The backward-compatibility runner
	// fills it in per baseline from its rules; every other suite leaves it empty, so a driver's
	// ExecuteQuery reads it and seeds everything by default.
	SeedExcludedColumns []string `json:"-"`

	// SourceBaseConfig is the working copy of source.json, parsed: the suite's own credentials,
	// database and prefixes, after isolateSuiteConfigs renamed what it isolates. ExecuteQuery connects with
	// it, so the harness and olake always drive the same source.
	SourceBaseConfig SourceConfig `json:"-"`

	// DestinationDB is the namespace this suite's syncs write to, read out of the catalog once
	// IsolateDestinationDB has suffixed it with the suite.
	DestinationDB string

	SkipSchemaEvolution bool

	// StreamsV1 runs olake against the deprecated streams.json (--catalog) instead of
	// available_streams.json + selected_streams.json. Remove with streams v1 support.
	StreamsV1 bool

	// Driver shape: the same for every suite this driver runs, so it is declared once here
	// rather than per test.
	Namespace    string
	ExecuteQuery ExecuteQueryFn `json:"-"`
	// Tables are the tables the suite drives, keyed by table key. A table operation of ExecuteQuery runs
	// on all of them, in key order. Every suite
	// sets them: integration.NewHandler, the compatibility suite for each side, and the driver tests for
	// memory, performance and their own suites.
	Tables map[string]*TableSpec `json:"-"`
}

type TestConfigOption func(*TestConfig)

// NewTestConfig builds a driver's config from what a suite cannot derive for itself: the source it
// reads and the namespace it drives. dataFormat names the driver's testdata subdirectory, for the
// drivers that have one.
func NewTestConfig(t *testing.T, driver constants.DriverType, namespace string, executeQuery ExecuteQueryFn, opts ...TestConfigOption) (*TestConfig, error) {
	t.Helper()
	cfg := &TestConfig{
		Driver:       string(driver),
		Namespace:    namespace,
		ExecuteQuery: executeQuery,
	}

	for _, opt := range opts {
		opt(cfg)
	}

	err := cfg.setup(t)
	if err != nil {
		return nil, err
	}

	return cfg, nil
}

func WithDriverVersion(version string) TestConfigOption {
	return func(c *TestConfig) {
		c.DriverVersion = version
	}
}

func WithImagePlatform(platform string) TestConfigOption {
	return func(c *TestConfig) {
		c.ImagePlatform = platform
	}
}

func WithDataFormat(dataFormat string) TestConfigOption {
	return func(c *TestConfig) {
		c.DataFormat = dataFormat
	}
}

// WithStreamsV1 runs the suite against streams.json (--catalog). Remove with streams v1 support.
func WithStreamsV1() TestConfigOption {
	return func(c *TestConfig) {
		c.StreamsV1 = true
	}
}

func (c *TestConfig) generateSuiteName(t *testing.T) {
	t.Helper()
	nonSuiteChars := regexp.MustCompile(`[^a-z0-9]+`)
	suite := strings.ToLower(t.Name())
	suite = strings.TrimPrefix(suite, "test")
	suite = strings.TrimPrefix(suite, string(c.Driver))
	c.Suite = strings.Trim(nonSuiteChars.ReplaceAllString(suite, "_"), "_")
}

// setup initializes the derived fields of the TestConfig and does the steup for configuring the test isolation like isolated configs
func (c *TestConfig) setup(t *testing.T) error {
	t.Helper()

	c.generateSuiteName(t)
	c.addTimingLogsMiddleware()

	if err := c.setupWorkingDir(t); err != nil {
		return err
	}
	if err := c.pullOrBuildDriverImage(t); err != nil {
		return err
	}
	if err := c.isolateSuiteConfigs(); err != nil {
		return err
	}

	sourceConfig, err := ReadSourceConfig(c.GetFilePath("source.json"))
	if err != nil {
		return fmt.Errorf("failed to read the source config of driver %q suite %q: %s", c.Driver, c.Suite, err)
	}
	c.SourceBaseConfig = sourceConfig
	t.Logf("test config: %s", c)

	return nil
}

func (c *TestConfig) String() string {
	config, _ := json.MarshalIndent(c, "", "  ")
	return string(config)
}

// pullOrBuildDriverImage just sets the driver image in case  builds the driver image against current codebase
func (c *TestConfig) pullOrBuildDriverImage(t *testing.T) (err error) {
	if c.DriverVersion == "" {
		c.DriverVersion = GetCurrentDriverVersion()
	}
	return c.resolveImage(t)
}

// resolveImage turns a version string into an image ref present on the local daemon:
//
//	"local"                            -> built from current code
//	"latest", "v0.6.5"                 -> olakego/source-<driver>:<spec>, pulled
//	"9f3c1ab", "sha:9f3c1ab"           -> built from a detached worktree at that commit
func (c *TestConfig) resolveImage(t *testing.T) error {
	if c.DriverVersion == defaultDriverVersion {
		return buildDriverImage(t, c)
	}
	// A commit id is abbreviated on the way in, and that short form becomes the image tag.
	if commitID, ok := ResolveToCommit(c.OlakeRootPath, c.DriverVersion); ok {
		c.DriverVersion = commitID
		return buildImageFromCommit(t, c, commitID)
	}

	return ensureImagePresent(t, c.GetDriverImage(), c.ImagePlatform)
}

func (c *TestConfig) addTimingLogsMiddleware() {
	executeFunc := c.ExecuteQuery
	c.ExecuteQuery = func(ctx context.Context, t *testing.T, cfg *TestConfig, operation string) {
		defer TrackPhaseTiming(t, c.Driver, fmt.Sprintf("query %q", operation))()
		executeFunc(ctx, t, cfg, operation)
	}
}

// TableKeys are the keys of the config's tables in key order: the tables a table operation of
// ExecuteQuery runs on. It fails the test when the config has no tables, so a table operation can
// never quietly run on none; every suite gives its config at least its default table.
func (c *TestConfig) TableKeys(t *testing.T) []string {
	t.Helper()
	if len(c.Tables) == 0 {
		t.Fatalf("the %s config has no tables: set cfg.Tables (at least the default table) before a table operation", c.Driver)
	}
	return slices.Sorted(maps.Keys(c.Tables))
}

// SetExecuteQuery replaces the config's query function, timed like the one NewTestConfig was
// given, for a suite that can only build its function once the config exists.
func (c *TestConfig) SetExecuteQuery(executeQuery ExecuteQueryFn) {
	c.ExecuteQuery = executeQuery
	c.addTimingLogsMiddleware()
}

// UniqueID identifies this run among every suite that can be running beside it: the driver and the
// suite itself. Everything a suite must not share is named after it.
func (c *TestConfig) UniqueID() string {
	return Combine(c.withSuite(c.Driver))
}

func (c *TestConfig) withSuite(base string) string {
	return Combine(base, c.Suite)
}

// TestTableName is the source table a suite drives. The suite suffix is what keeps concurrent
// suites off each other's table -- without it they race the same DROP/CREATE.
func (c *TestConfig) TableName(tableKey string) string {
	return Combine("test_table_olake", tableKey, c.Suite)
}

// CatalogTables returns a CatalogTable for every table in Tables, in key order, holding only its key:
// rendered with them, the catalog takes the template's defaults.
func (c *TestConfig) CatalogTables() []CatalogTable {
	tables := make([]CatalogTable, 0, len(c.Tables))
	for _, key := range slices.Sorted(maps.Keys(c.Tables)) {
		tables = append(tables, CatalogTable{Key: key})
	}
	return tables
}

// TableNames returns the source table name of every table in Tables, in key order.
func (c *TestConfig) TableNames() []string {
	names := make([]string, 0, len(c.Tables))
	for _, key := range slices.Sorted(maps.Keys(c.Tables)) {
		names = append(names, c.TableName(key))
	}
	return names
}

// DestinationPartitionRegex is the stream's partition regex for a destination type: ParquetPartitionRegex for "parquet",
// IcebergPartitionRegex for "iceberg". Any other type is a bug in the caller and panics.
func (s StreamSettings) DestinationPartitionRegex(destinationType string) string {
	switch destinationType {
	case "iceberg":
		return s.IcebergPartitionRegex
	case "parquet":
		return s.ParquetPartitionRegex
	}
	panic(fmt.Sprintf("DestinationPartitionRegex: unknown destination type %q", destinationType))
}

// PartitionColumns are the source columns the stream's partition regex for a destination type names: the first
// token of each "{column,...}" group.
func (s StreamSettings) PartitionColumns(destinationType string) []string {
	var columns []string
	for _, group := range partitionGroup.FindAllStringSubmatch(s.DestinationPartitionRegex(destinationType), -1) {
		column, _, _ := strings.Cut(group[1], ",")
		if column = strings.TrimSpace(column); column != "" {
			columns = append(columns, column)
		}
	}
	return columns
}

var partitionGroup = regexp.MustCompile(`\{([^}]*)\}`)

func (c *TestConfig) GetDriverImage() string {
	return fmt.Sprintf("olakego/source-%s:%s", c.Driver, c.DriverVersion)
}

// GetFilePath addresses a file in the suite's working directory by name -- the configs, the
// catalog, state and stats all live there, and the container reads them under the same names.
func (c *TestConfig) GetFilePath(fileName string) string {
	return filepath.Join(c.TestWorkingDir, fileName)
}

// GetFixturePath addresses a committed fixture in the driver's testdata directory, for the one
// thing a run must outlive its working directory: the benchmark history the perf suite appends to.
// Everything else a suite reads is the working copy setupWorkingDir made, via GetFilePath.
func (c *TestConfig) GetFixturePath(fileName string, dataFormat ...string) string {
	return filepath.Join(c.OlakeRootPath, "tests", c.Driver, "testdata", filepath.Join(dataFormat...), fileName)
}

// setupWorkingDir gives the suite a private working directory holding its own copy of every config
// the driver container reads, so the repo fixtures stay read-only and concurrent suites never share
// a writable file. The shared fixtures land first and the driver's own overwrite them by name, so a
// driver overrides a common config just by committing a file of the same name.
func (c *TestConfig) setupWorkingDir(t *testing.T) (err error) {
	c.TestWorkingDir = t.TempDir()

	c.OlakeRootPath, err = RepoRoot()
	if err != nil {
		return fmt.Errorf("failed to determine the repo root; the tests run from a git checkout: %s", err)
	}

	// static committed files(called fixtures) are copied into the working dir.
	// It contains the source and destination configs, the catalog and the initial state
	commonFixturesDir := filepath.Join(c.OlakeRootPath, "tests/testdata")
	if err := CopyDirFiles(commonFixturesDir, c.TestWorkingDir); err != nil {
		return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", commonFixturesDir, c.TestWorkingDir, err)
	}
	entries, err := os.ReadDir(commonFixturesDir)
	if err != nil {
		return fmt.Errorf("failed to read %s: %s", commonFixturesDir, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		subdir := filepath.Join(commonFixturesDir, entry.Name())
		if err := CopyDirFiles(subdir, c.TestWorkingDir); err != nil {
			return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", subdir, c.TestWorkingDir, err)
		}
	}
	driverFixturesDir := filepath.Join(c.OlakeRootPath, "tests", c.Driver, "testdata", c.DataFormat)
	if err := CopyDirFiles(driverFixturesDir, c.TestWorkingDir); err != nil {
		return fmt.Errorf("failed to copy the fixtures of %s into %s: %s", driverFixturesDir, c.TestWorkingDir, err)
	}
	return nil
}

// isolateSuiteConfigs derives every config the driver container reads from its committed base, so the base
// files stay untouched, and retargets the copies at the names this suite owns. The catalog is not one of
// them: it needs the suite's tables, so integration.NewHandler renders it once they are known.
func (c *TestConfig) isolateSuiteConfigs() error {
	enableArrowWrites := func(destinationConf map[string]interface{}) error {
		writer, ok := destinationConf["writer"].(map[string]interface{})
		if !ok {
			return fmt.Errorf("no writer object in iceberg_s3_destination.json")
		}
		writer["arrow_writes"] = true

		return nil
	}

	err := CopyJSONWithEdit(c.GetFilePath("iceberg_s3_destination.json"), c.GetFilePath("iceberg_s3_destination_arrow.json"), enableArrowWrites)
	if err != nil {
		return fmt.Errorf("failed to derive the arrow destination config of driver %q suite %q: %s", c.Driver, c.Suite, err)
	}

	if err := c.getOrRenderConfig("source.template.json", "source.json"); err != nil {
		return fmt.Errorf("failed to isolate the source config of driver %q for suite %q: %s", c.Driver, c.Suite, err)
	}

	return nil
}

// getOrRenderConfig checks if we need to get the configFile provided by the caller or render it from committed template.
// NOTE: Currently all the tests use templates except PerformanceTests which provides the configs directly.
func (c *TestConfig) getOrRenderConfig(template, configPath string) error {
	_, err := os.Stat(c.GetFilePath(configPath))
	if errors.Is(err, os.ErrNotExist) {
		return c.RenderConfig(template, configPath)
	} else if err != nil {
		return err
	}

	return nil
}

// RenderConfig expands the placeholders of the committed template and writes the result to outputFile
func (c *TestConfig) RenderConfig(template, outputFile string) error {
	// No table: a config template names no table, so ${table} has nothing to render.
	expanded, err := c.renderTemplate(template, CatalogTable{})
	if err != nil {
		return err
	}
	return WriteHostFile(c.GetFilePath(outputFile), expanded)
}

// CatalogTable is one table a catalog template is rendered for: its key and the values its
// placeholders take. A value left empty renders the default the template gives its placeholder.
type CatalogTable struct {
	Key            string   // ${table}, ${TABLE}
	Namespace      string   // ${namespace}
	PartitionRegex string   // ${partition_regex}
	SyncMode       string   // ${sync_mode}
	CursorField    string   // ${cursor_field}
	FilterConfig   string   // ${filter_config}: the filter as a JSON object, in text
	TextFilter     string   // ${filter}: the stream's text filter
	Normalization  *bool    // ${normalization}; nil renders the template's default
	UpdateType     string   // ${update_type}
	AppendMode     *bool    // ${append_mode}; nil renders the template's default
	DedupKeys      []string // ${dedup_keys}
	PrimaryKey     []string // ${primary_key}
}

// boolText spells an optional bool the way a placeholder renders it; nil is unset.
func boolText(value *bool) string {
	if value == nil {
		return ""
	}
	return strconv.FormatBool(*value)
}

// renderTemplate expands the placeholders of the committed template for table.
func (c *TestConfig) renderTemplate(template string, table CatalogTable) ([]byte, error) {
	raw, err := os.ReadFile(c.GetFilePath(template))
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %s", template, err)
	}
	expanded, err := c.expandPlaceholders(raw, table)
	if err != nil {
		return nil, fmt.Errorf("failed to expand %s: %s", template, err)
	}
	return expanded, nil
}

// placeholder matches the ${name} and ${name:-default} forms alone: the source configs carry
// credentials, and a secret holding a bare $ has to survive rendering untouched.
var placeholder = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expandPlaceholders substitutes the placeholders a committed config is spelled with, so the file
// reads as what it renders:
//   - ${suite} and ${table} are the suite and the table key; ${SUITE} and ${TABLE} spell them in
//     upper case, for the drivers whose identifiers are uppercase.
//   - ${namespace}, ${partition_regex}, ${sync_mode}, ${cursor_field}, ${filter_config}, ${filter},
//     ${normalization}, ${update_type}, ${append_mode}, ${dedup_keys} and ${primary_key} are a
//     table's namespace and settings (see CatalogTable).
//     A test that sets one gets its value; otherwise ${name:-default} renders the default written in
//     the template, and ${name} renders empty. They sit inside JSON strings, so a value is escaped
//     for one.
func (c *TestConfig) expandPlaceholders(raw []byte, table CatalogTable) ([]byte, error) {
	settings := map[string]string{
		"namespace":       table.Namespace,
		"partition_regex": table.PartitionRegex,
		"sync_mode":       table.SyncMode,
		"cursor_field":    table.CursorField,
		"filter_config":   table.FilterConfig,
		"filter":          table.TextFilter,
		"normalization":   boolText(table.Normalization),
		"update_type":     table.UpdateType,
		"append_mode":     boolText(table.AppendMode),
		"dedup_keys":      strings.Join(table.DedupKeys, ","),
		"primary_key":     strings.Join(table.PrimaryKey, ","),
	}
	var unknown []string
	expanded := placeholder.ReplaceAllFunc(raw, func(match []byte) []byte {
		groups := placeholder.FindSubmatch(match)
		switch name := string(groups[1]); name {
		case "suite":
			return []byte(c.Suite)
		case "SUITE":
			return []byte(strings.ToUpper(c.Suite))
		case "table":
			return []byte(table.Key)
		case "TABLE":
			return []byte(strings.ToUpper(table.Key))
		default:
			value, known := settings[name]
			if !known {
				unknown = append(unknown, name)
				return match
			}
			if value == "" {
				return groups[3] // the template's default, already written as JSON string text
			}
			quoted, _ := json.Marshal(value)
			return quoted[1 : len(quoted)-1]
		}
	})
	if len(unknown) > 0 {
		return nil, fmt.Errorf("undefined placeholder(s) %s: a config can only carry ${suite}, ${SUITE}, ${table}, ${TABLE} and the settings of a CatalogTable", strings.Join(unknown, ", "))
	}
	return expanded, nil
}

// The helpers below edit the driver's config/catalog files on the host; the container sees the
// changes through the /testdata mount.

// EditJSONFile reads path, applies edit to the decoded document, and writes it back.
func EditJSONFile(path string, edit func(doc map[string]interface{}) error) error {
	doc, err := readJSONDoc(path)
	if err != nil {
		return err
	}
	if err := edit(doc); err != nil {
		return err
	}
	return writeJSONDoc(path, doc)
}

// readJSONDoc reads and decodes the JSON object at path.
func readJSONDoc(path string) (map[string]interface{}, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read %s: %s", path, err)
	}
	doc, err := ParseJSONDoc(raw)
	if err != nil {
		return nil, fmt.Errorf("failed to parse %s: %s", path, err)
	}
	return doc, nil
}

// writeJSONDoc encodes doc as indented JSON and writes it to path.
func writeJSONDoc(path string, doc map[string]interface{}) error {
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal %s: %s", path, err)
	}
	return WriteHostFile(path, out)
}

// WriteHostFile writes to the shared /testdata mount, unlinking first. DockerRunArgs runs the
// container as the test user, but as root when it cannot look the user up. On Linux the test user
// can replace a root-owned file a previous run left behind, but cannot truncate it.
func WriteHostFile(path string, data []byte) error {
	_ = os.Remove(path)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// NormalizeStreamName uppercases the stream name for drivers whose catalogs store
// uppercase identifiers (e.g. Oracle).
func NormalizeStreamName(driver, streamName string) string {
	return Ternary(slices.Contains(constants.UppercaseStreamDrivers, constants.DriverType(driver)), strings.ToUpper(streamName), streamName).(string)
}

// IsolateDestinationDB suffixes every stream's destination_database with the suite and records it as
// DestinationDB: the driver writes a baked destination_database verbatim, ignoring the prefix flag.
func (c *TestConfig) IsolateDestinationDB() error {
	return c.Catalog().Edit(func(doc map[string]interface{}) error {
		entries, _ := doc["streams"].([]interface{})
		for _, entry := range entries {
			wrapper, ok := entry.(map[string]interface{})
			if !ok {
				continue
			}
			stream, ok := wrapper["stream"].(map[string]interface{})
			if !ok {
				continue
			}
			destinationDB, ok := stream["destination_database"].(string)
			if !ok || destinationDB == "" {
				continue
			}
			destinationDB = c.withSuite(destinationDB)
			stream["destination_database"] = destinationDB
			c.DestinationDB = strings.ReplaceAll(destinationDB, ":", "_")
		}
		return nil
	})
}

// StreamSettings are the settings of one stream: its partition regex for each destination, its filter config, the
// columns left out of it, and the cursor its incremental syncs read. Empty fields mean none.
type StreamSettings struct {
	// IcebergPartitionRegex and ParquetPartitionRegex are the stream's partition regex, one per destination, because
	// the two writers read different formats: Iceberg "/{column,transform}" and Parquet
	// "/{column,default,granularity}". The Parquet writer leaves out a group in the Iceberg format without an error,
	// so a stream partitioned on both destinations names both. Empty leaves that destination unpartitioned. Read
	// them through DestinationPartitionRegex.
	IcebergPartitionRegex string
	ParquetPartitionRegex string
	FilterConfig          string
	// TextFilter is the stream's text filter (the selected stream's "filter" field), such as `age > 18 and
	// status = "active"`. A sync uses it only when the stream has no FilterConfig or normalization is off
	// (types.ConfiguredStream.GetFilter). It is pushed down to the source in the full load and is not applied in the
	// destination, so the rows a CDC or incremental sync reads are not filtered. The catalog render writes it
	// (${filter}, testutils.CatalogTable.TextFilter); UpdateSelectedStreams leaves the "filter" field as it is.
	TextFilter      string
	ExcludedColumns []string
	// CursorField is the cursor_field an incremental sync of the stream sets, "primary:fallback"
	// when it has a fallback. UpdateSelectedStreams does not write it: the incremental cases do.
	CursorField string
	// PrimaryKey is the column the stream is keyed on, when the suite needs another than the
	// driver's default. The catalog render writes it, and ExecuteQuery reads it from
	// cfg.Tables[tableKey], for a driver that creates its source table with it (MySQL).
	PrimaryKey string
	// Normalization is the stream's normalization setting; nil is on, which is what every suite ran with before the
	// field. Off, the writer keeps each row as JSON in one "data" column beside the olake columns (Iceberg keeps its
	// partition columns as columns too), and the stream's filter_config is not applied. Read it through
	// NormalizationEnabled.
	Normalization *bool
	// UseSourceColumnNames is the stream's use_source_column_names setting: on, the destination keeps each source
	// column name as it is instead of the reformatted one (types.ConfiguredStream.ResolveColumnName). Off (the
	// default) leaves the catalog's value, false in every template, untouched.
	UseSourceColumnNames bool
	// AppendMode is the stream's append_mode setting; nil leaves the template's default. A source that appends by
	// default (S3) sets it to false, with PrimaryKey, for a suite whose updates must replace rows.
	AppendMode *bool
}

// NormalizationEnabled reports whether the stream is synced with normalization on: true unless Normalization is set
// to false.
func (s StreamSettings) NormalizationEnabled() bool {
	return s.Normalization == nil || *s.Normalization
}

// StreamSelection is one table's entry for UpdateSelectedStreams: the stream to keep selected, the partition regex
// it is written with (the one of the destination the next syncs run against, see StreamSettings.DestinationPartitionRegex),
// and the other settings that apply to that stream alone.
type StreamSelection struct {
	Name           string
	PartitionRegex string
	StreamSettings
}

// UpdateSelectedStreams rewrites selected_streams so only the given streams stay selected, with
// each stream's own normalization (on unless the stream turns it off), partition regex, filter config and excluded
// columns applied; it leaves the stream's text filter ("filter") as the catalog render wrote it. It must be one edit for
// all streams: it replaces the namespace's selection, so a second call for another stream would drop the first. A
// stream missing from selected_streams is an error.
func UpdateSelectedStreams(config *TestConfig, namespace string, selections []StreamSelection) error {
	if len(selections) == 0 {
		return nil
	}
	selectionByStream := make(map[string]StreamSelection, len(selections))
	for _, selection := range selections {
		selectionByStream[NormalizeStreamName(config.Driver, selection.Name)] = selection
	}
	notFound := make(map[string]bool, len(selectionByStream))
	for name := range selectionByStream {
		notFound[name] = true
	}

	return config.Catalog().Edit(func(doc map[string]interface{}) error {
		selected, _ := doc["selected_streams"].(map[string]interface{})
		nsStreams, _ := selected[namespace].([]interface{})
		kept := make([]interface{}, 0, len(nsStreams))
		for _, raw := range nsStreams {
			stream, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			streamName := fmt.Sprint(stream["stream_name"])
			selection, wanted := selectionByStream[streamName]
			if !wanted {
				continue
			}
			var filter interface{} = map[string]interface{}{}
			if selection.FilterConfig != "" {
				if err := json.Unmarshal([]byte(selection.FilterConfig), &filter); err != nil {
					return fmt.Errorf("failed to parse filter config of stream %s: %s", selection.Name, err)
				}
			}
			delete(notFound, streamName)
			stream["normalization"] = selection.NormalizationEnabled()
			if selection.UseSourceColumnNames {
				stream["use_source_column_names"] = true
			}
			if selection.AppendMode != nil {
				stream["append_mode"] = *selection.AppendMode
			}
			stream["partition_regex"] = selection.PartitionRegex
			stream["filter_config"] = filter
			excluded := make(map[string]bool, len(selection.ExcludedColumns))
			for _, column := range selection.ExcludedColumns {
				if column != "" {
					excluded[column] = true
				}
			}
			if len(excluded) > 0 {
				excludeColumns(doc, namespace, streamName, stream, excluded)
			}
			kept = append(kept, stream)
		}
		if len(notFound) > 0 {
			return fmt.Errorf("streams %v not found in namespace %q", slices.Sorted(maps.Keys(notFound)), namespace)
		}
		doc["selected_streams"] = map[string]interface{}{namespace: kept}
		return nil
	})
}

// excludeColumns drops the excluded columns from a selected stream's selected_columns. A
// selected_streams entry discover writes under streams v2 leaves selected_columns unset, which
// selects every column, so the list is then built from the stream's selectable_columns. A catalog
// with neither, from an older build, is left as it is.
func excludeColumns(doc map[string]interface{}, namespace, streamName string, stream map[string]interface{}, excluded map[string]bool) {
	if selectedColumns, ok := stream["selected_columns"].(map[string]interface{}); ok {
		if columns, ok := selectedColumns["columns"].([]interface{}); ok {
			selectedColumns["columns"] = withoutColumns(columns, excluded)
		}
		return
	}
	available := AvailableStreamEntry(doc, namespace, streamName)
	if available == nil {
		return
	}
	columns, ok := available["selectable_columns"].([]interface{})
	if !ok {
		return
	}
	stream["selected_columns"] = map[string]interface{}{"columns": withoutColumns(columns, excluded), "sync_new_columns": true}
}

func withoutColumns(columns []interface{}, excluded map[string]bool) []interface{} {
	remaining := make([]interface{}, 0, len(columns))
	for _, column := range columns {
		if !excluded[fmt.Sprint(column)] {
			remaining = append(remaining, column)
		}
	}
	return remaining
}

func CopyFile(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return fmt.Errorf("failed to read %s: %s", src, err)
	}
	return WriteHostFile(dst, data)
}

// SaveStateFile copies state.json to the checkpoint state file.
func SaveStateFile(config *TestConfig) error {
	return CopyFile(config.GetFilePath("state.json"), config.GetFilePath("state_checkpoint.json"))
}

// RestoreStateFile replaces state.json with the previously saved checkpoint backup.
func RestoreStateFile(config *TestConfig) error {
	return CopyFile(config.GetFilePath("state_checkpoint.json"), config.GetFilePath("state.json"))
}

// syncTestCase represents a test case for sync operations
// RenderOlakeFailure formats a failed sync's exit, translating the one code worth translating: 137 is
// SIGKILL, which in this harness almost always means the --memory cap or the docker VM OOM-killed
func RenderOlakeFailure(code int, err error, out []byte) error {
	hint := ""
	if code == 137 {
		hint = " [exit 137 = SIGKILL: the container was OOM-killed -- see the --memory cap and the docker VM's total memory]"
	}
	if err != nil {
		return fmt.Errorf("sync failed (%d)%s: %s\n%s", code, hint, err, out)
	}
	return fmt.Errorf("sync failed (%d)%s\n%s", code, hint, out)
}

// KeepTestData reports whether the test suite should keep the source data after a run, for debugging.
func KeepTestData() bool {
	return strings.EqualFold(os.Getenv(KeepTestDataEnvVar), "true")
}
