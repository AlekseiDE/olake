package constants

import (
	"cmp"
	"fmt"
	"os"
	"strconv"
	"time"
)

const (
	DefaultRetryCount      = 3
	DefaultThreadCount     = 3
	DefaultDiscoverTimeout = 5 * time.Minute
	DefaultRetryTimeout    = 60 * time.Second
	GRPCRequestTimeout     = 3600 * time.Second
	DestError              = "destination error"
	ParquetFileExt         = "parquet"
	PartitionRegexIceberg  = `\{([^,]+),\s*([^}]+)\}`
	PartitionRegexParquet  = `\{([^}]+)\}`
	MongoPrimaryID         = "_id"
	OlakeID                = "_olake_id"
	OlakeTimestamp         = "_olake_timestamp"
	OpType                 = "_op_type"
	StringifiedData        = "data"
	DefaultReadPreference  = "secondaryPreferred"
	EncryptionKey          = "OLAKE_ENCRYPTION_KEY"
	EnvStorageMode         = "OLAKE_STORAGE_MODE"
	StorageModeS3          = "s3"
	EnvS3Region            = "OLAKE_S3_REGION"
	EnvS3AccessKeyID       = "OLAKE_S3_ACCESS_KEY_ID"
	EnvS3SecretAccessKey   = "OLAKE_S3_SECRET_ACCESS_KEY" // #nosec G101 -- env var name, not a credential
	EnvS3Endpoint          = "OLAKE_S3_ENDPOINT"
	EnvS3ConfigFolder      = "OLAKE_S3_CONFIG_FOLDER"
	ConfigFolder           = "CONFIG_FOLDER"
	StatePath              = "STATE_PATH"
	StreamsPath            = "STREAMS_PATH"
	AvailableStreamsPath   = "AVAILABLE_STREAMS_PATH"
	SelectedStreamsPath    = "SELECTED_STREAMS_PATH"
	DifferencePath         = "DIFFERENCE_STREAMS_PATH"
	// output paths of a streams v2 difference
	DifferenceAvailableStreamsPath = "DIFFERENCE_AVAILABLE_STREAMS_PATH"
	DifferenceSelectedStreamsPath  = "DIFFERENCE_SELECTED_STREAMS_PATH"
	// RecommendedCDCLogRetention is the change-log retention (binlog, oplog) recommended so a
	// paused sync can resume without a full resync.
	RecommendedCDCLogRetention = 7 * 24 * time.Hour
	// UpdateMethodCDC and UpdateMethodStandalone are the "type" values of the update_method
	// config object, which is how a source selects CDC.
	UpdateMethodCDC        = "CDC"
	UpdateMethodStandalone = "Standalone"
	// DestinationDatabasePrefix is used as prefix for destination database name
	DestinationDatabasePrefix   = "DESTINATION_DATABASE_PREFIX"
	DB2StateTimestampFormat     = "2006-01-02 15:04:05.000000"
	DefaultStateTimestampFormat = "2006-01-02T15:04:05.000000000Z"
	// StateDateFormat and StateDateTimeFormat write date and wall-clock (no zone) values into state cursors
	// and, with normalization off, into the data column. Both are stored formats: do not change them.
	StateDateFormat = "2006-01-02"
	// StateDateTimeFormat keeps up to 9 fraction digits, dropping trailing zeros
	StateDateTimeFormat = "2006-01-02T15:04:05.999999999"
	// DistributionLower and DistributionUpper define the acceptable range
	// of the distribution factor for validating evenly distributed numeric PKs.
	DistributionLower = 0.05
	DistributionUpper = 1000.0
	// MysqlChunkAcceptanceRatio defines the minimum ratio of expected chunks that must be generated
	// for the split to be considered valid.
	MysqlChunkAcceptanceRatio = float64(0.8)
	// SamplePercentMin / SamplePercentMax define the clamped range for TABLESAMPLE /
	// SAMPLE BLOCK percentage used by physloc and ROWID chunk boundary estimation.
	// 0.01 is the practical floor below which page-level sampling may return zero
	// rows; 50 caps worst-case I/O so a bad row-count estimate cannot escalate to a
	// near-full scan.
	SamplePercentMin = float64(0.01)
	SamplePercentMax = float64(50.0)
	// SampleRowsPerChunkMultiplier controls sample density: each target chunk gets
	// ~10 sample points to pick a boundary from, producing even spacing even when
	// blocks/pages are clustered (e.g. freshly inserted rows land on adjacent pages).
	SampleRowsPerChunkMultiplier = int64(10)

	// CdcTimestamp is the column name olake writes the CDC event timestamp into.
	CdcTimestamp = "_cdc_timestamp"

	// The memory benchmark tests set these, in MB, to run a miniature sync; unset, each size keeps its default.
	EffectiveParquetSizeTestEnv       = "OLAKE_TEST_EFFECTIVE_PARQUET_SIZE_MB"
	MaxDestinationBatchTestEnv        = "OLAKE_TEST_MAX_DESTINATION_BATCH_MB"
	ArrowDataFileSizeTestEnv          = "OLAKE_TEST_ARROW_DATA_FILE_SIZE_MB"
	ArrowDeleteFileSizeTestEnv        = "OLAKE_TEST_ARROW_DELETE_FILE_SIZE_MB"
	UnavailableValuesCacheSizeTestEnv = "OLAKE_TEST_UNAVAILABLE_VALUES_CACHE_MB"

	// The integration tests set this, in seconds, to retry fast; unset, the first retry waits DefaultRetryTimeout.
	RetryWaitTestEnv = "OLAKE_TEST_RETRY_WAIT_SECONDS"

	// Index store constants
	IndexDBDir                = "OLAKE_INDEX_DB_DIR"
	IndexDBCacheSizePerStream = "OLAKE_INDEX_DB_CACHE_SIZE"
	MaxOpenFilesPerStream     = "OLAKE_INDEX_DB_MAX_OPEN_FILES"
	DefaultDirName            = "olake-table-index"
	DefaultCacheSizeMB        = 128              // 128 MB default block cache
	DefaultMemTableSize       = 64 * 1024 * 1024 // 64 MB default memtable
	DefaultMaxOpenFiles       = 1000

	// UnavailableValue is written for a column the source could not send
	// (Postgres unchanged TOAST when the replica identity is not FULL).
	UnavailableValue = "__olake_unavailable_value__"
)

// intFromEnv is the positive integer the env var sets, or 0 when it sets none.
func intFromEnv(env string) int64 {
	if value, err := strconv.ParseInt(os.Getenv(env), 10, 64); err == nil && value > 0 {
		return value
	}
	return 0
}

// SizeFromEnv is the size in MB the env var sets, in bytes, or defaultBytes when it is not a positive integer.
func SizeFromEnv(env string, defaultBytes int64) int64 {
	return cmp.Or(intFromEnv(env)*1024*1024, defaultBytes)
}

var (
	// EffectiveParquetSize is the effective size in bytes considering 256mb targeted parquet size, compression ratio as 8
	EffectiveParquetSize = SizeFromEnv(EffectiveParquetSizeTestEnv, int64(256)*1024*1024*int64(8))
	// MaxDestinationBatchBytes is the maximum source bytes held in a writer thread buffer before flush.
	MaxDestinationBatchBytes = SizeFromEnv(MaxDestinationBatchTestEnv, int64(1)*1024*1024*1024) // 1 GB
	// RetryWait is the wait before a sync's first retry: the whole seconds RetryWaitTestEnv sets, or
	// DefaultRetryTimeout when it is not a positive integer.
	RetryWait = cmp.Or(time.Duration(intFromEnv(RetryWaitTestEnv))*time.Second, DefaultRetryTimeout)
)

// DriverType identifies a source/destination driver.
type DriverType string

const (
	MongoDB  DriverType = "mongodb"
	Postgres DriverType = "postgres"
	MySQL    DriverType = "mysql"
	Oracle   DriverType = "oracle"
	DB2      DriverType = "db2"
	S3       DriverType = "s3"
	Kafka    DriverType = "kafka"
	MSSQL    DriverType = "mssql"
)

// Drivers where filters are applied in memory after full refresh data is read.
var FullRefreshPostReadFilterDrivers = []DriverType{S3, Kafka}

// Kafka tombstones have no filter columns, so CDC delete records (op "d") bypass
// condition matching in FilterRecords and pass through unfiltered.
var CDCKeepDeletesThroughFilterDrivers = []DriverType{Kafka}

// DefaultAppendModeDrivers are drivers whose discovered streams default to append-only sync.
var DefaultAppendModeDrivers = []DriverType{S3, Kafka}

var RelationalDrivers = []DriverType{Postgres, MySQL, Oracle, DB2, MSSQL}

var ParallelCDCDrivers = []DriverType{MongoDB, MSSQL}
var ErrNonRetryable = fmt.Errorf("failed with non retryable error")
var ErrGlobalContextGroup = fmt.Errorf("global context group error")

// DriversRequiringIncrementalFormatter are drivers that require special formatting for incremental value
var DriversRequiringIncrementalFormatter = []DriverType{Oracle, DB2, MSSQL}

var RESTCatalogs = []string{
	"rest",
	"lakekeeper",
	"seaweedfs",
	"nessie",
	"s3tables",
	"unity",
	"polaris",
	"biglake",
	"horizon",
}
