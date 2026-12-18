package parquet

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/parquet/azure"
	s3store "github.com/datazip-inc/olake/destination/parquet/s3"
	"github.com/datazip-inc/olake/types"
	"github.com/stretchr/testify/require"
)

func TestLoad2PCState(t *testing.T) {
	ctx := context.Background()

	// With no staging work, setup returns the checkpoint from metadata.json.
	t.Run("returns durable metadata", func(t *testing.T) {
		p, store := testS3Parquet(t, "current-thread", false)
		expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":10}`}
		testWriteMetadata(t, p, store, expected)

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Equal(t, expected, state)
	})

	// A long full-refresh ID uses a bounded staging path and is restored during recovery.
	t.Run("recovers finished full refresh staging", func(t *testing.T) {
		p, store := testS3Parquet(t, "current-thread", true)
		threadID := "s3.table_min[[" + strings.Repeat("parquet/table/seed.parquet ", 20) + "]]-max[18884]"
		prefix := p.backfillStagingPrefix(threadID)
		stagingDir := strings.TrimSuffix(strings.TrimPrefix(prefix, p.stagingRootPrefix()), "/")
		require.Len(t, stagingDir, sha256.Size*2)
		store.Put(prefix+"bucket_1/data.parquet", []byte("full-refresh"))
		finishData, err := backfillFinishState(threadID)
		require.NoError(t, err)
		store.Put(prefix+parquet2PCFinishFile, finishData)

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Contains(t, state.FullRefreshCommittedIDs, threadID)
		require.True(t, *state.DedupInserts)
		require.Equal(t, []byte("full-refresh"), store.Get(p.store.ObjectKey(p.basePath+"/bucket_1/data.parquet")))
		require.Empty(t, store.Keys(prefix))
	})

	// A finished shared commit restores its data and CDC/incremental checkpoint.
	t.Run("recovers finished shared staging", func(t *testing.T) {
		p, store := testS3Parquet(t, "cdc-thread", false)
		expected := &types.MetadataState{State: `{"lsn":"1/20"}`}
		finishData, _, err := streamFinishState(expected)
		require.NoError(t, err)
		store.Put(p.stagingObjectKey("bucket_1/data.parquet"), []byte("cdc"))
		store.Put(p.sharedFinishObjectKey(), finishData)

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Equal(t, expected, state)
		require.Equal(t, []byte("cdc"), store.Get(p.store.ObjectKey(p.basePath+"/bucket_1/data.parquet")))
		require.Empty(t, store.Keys(p.stagingRootPrefix()))
	})

	// Full-refresh staging without finish.json is not committed and is discarded.
	t.Run("deletes unfinished full refresh staging", func(t *testing.T) {
		p, store := testS3Parquet(t, "current-thread", true)
		prefix := p.backfillStagingPrefix("failed-thread")
		store.Put(prefix+"orphan.parquet", []byte("incomplete"))

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Nil(t, state)
		require.Empty(t, store.Keys(prefix))
	})

	// Shared staging without finish.json is not committed and is discarded.
	t.Run("deletes unfinished shared staging", func(t *testing.T) {
		p, store := testS3Parquet(t, "cdc-thread", false)
		store.Put(p.stagingObjectKey("orphan.parquet"), []byte("incomplete"))

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Nil(t, state)
		require.Empty(t, store.Keys(p.stagingRootPrefix()))
	})

	// Recovery promotes only objects that remain after an interrupted copy.
	t.Run("continues partial promotion", func(t *testing.T) {
		p, store := testS3Parquet(t, "incremental-thread", false)
		expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
		finishData, _, err := streamFinishState(expected)
		require.NoError(t, err)
		store.Put(p.store.ObjectKey(p.basePath+"/bucket_1/already-promoted.parquet"), []byte("first"))
		store.Put(p.stagingObjectKey("bucket_2/remaining.parquet"), []byte("second"))
		store.Put(p.sharedFinishObjectKey(), finishData)

		state, err := p.load2PCState(ctx)
		require.NoError(t, err)
		require.Equal(t, expected, state)
		require.Equal(t, []byte("first"), store.Get(p.store.ObjectKey(p.basePath+"/bucket_1/already-promoted.parquet")))
		require.Equal(t, []byte("second"), store.Get(p.store.ObjectKey(p.basePath+"/bucket_2/remaining.parquet")))
		require.Empty(t, store.Keys(p.stagingRootPrefix()))
	})

	// Malformed finish metadata stops recovery instead of discarding staged data.
	t.Run("rejects invalid finish state", func(t *testing.T) {
		p, store := testS3Parquet(t, "invalid-thread", false)
		store.Put(p.sharedFinishObjectKey(), []byte("{"))

		_, err := p.load2PCState(ctx)
		require.ErrorContains(t, err, "failed to unmarshal parquet 2pc finish state")
	})
}

func TestStagingPaths(t *testing.T) {
	tests := []struct {
		name           string
		backfill       bool
		expectedPrefix string
	}{
		{
			name:           "full refresh",
			backfill:       true,
			expectedPrefix: "root/namespace/table/_olake_2pc/39200d1e8a8dbbb6d7bcea51e02b99f062d32a5f83151e8c5a9fab79576245dd/",
		},
		{
			name:           "cdc and incremental",
			expectedPrefix: "root/namespace/table/_olake_2pc/",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, _ := testS3Parquet(t, "thread", tt.backfill)
			setStorePrefix(t, p, "root")

			require.Equal(t, tt.expectedPrefix, p.currentStagingPrefix())
			require.Equal(t, tt.expectedPrefix+"partition/data.parquet", p.stagingObjectKey("partition/data.parquet"))
			if tt.backfill {
				require.Equal(t, tt.expectedPrefix+parquet2PCFinishFile, p.backfillFinishObjectKey("thread"))
			} else {
				require.Equal(t, tt.expectedPrefix+parquet2PCFinishFile, p.sharedFinishObjectKey())
			}
			require.Equal(t, "root/namespace/table/metadata.json", p.metadataObjectKey())
		})
	}
}

func TestCloseCommits2PCState(t *testing.T) {
	ctx := context.Background()
	dedupInserts := true
	tests := []struct {
		name          string
		threadID      string
		backfill      bool
		writeRecord   bool
		existingState *types.MetadataState
		metadataState *types.MetadataState
		typedNilState bool
		expectedState *types.MetadataState
		expectedFiles int
		expectedError string
	}{
		// Full refresh commits the chunk ID after promoting its data.
		{
			name:        "full refresh",
			threadID:    "full-refresh-thread",
			backfill:    true,
			writeRecord: true,
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"full-refresh-thread"},
				DedupInserts:            &dedupInserts,
			},
			expectedFiles: 1,
		},
		// Each chunk's ID joins those of the chunks committed before it.
		{
			name:          "second chunk of a full refresh",
			threadID:      "second-chunk",
			backfill:      true,
			writeRecord:   true,
			existingState: &types.MetadataState{FullRefreshCommittedIDs: []string{"first-chunk"}},
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"first-chunk", "second-chunk"},
				DedupInserts:            &dedupInserts,
			},
			expectedFiles: 1,
		},
		// A chunk whose cleanup failed is committed again by the recovery, under the same ID.
		{
			name:          "chunk committed before",
			threadID:      "first-chunk",
			backfill:      true,
			existingState: &types.MetadataState{FullRefreshCommittedIDs: []string{"first-chunk"}},
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"first-chunk"},
				DedupInserts:            &dedupInserts,
			},
		},
		// Incremental state is updated without dropping full-refresh progress.
		{
			name:          "incremental",
			threadID:      "incremental-thread",
			writeRecord:   true,
			existingState: &types.MetadataState{FullRefreshCommittedIDs: []string{"full-refresh-thread"}},
			metadataState: &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`},
			expectedState: &types.MetadataState{
				ID:                      "incremental-thread",
				State:                   `{"cursor":30}`,
				FullRefreshCommittedIDs: []string{"full-refresh-thread"},
			},
			expectedFiles: 1,
		},
		// Empty full-refresh chunks still need a durable committed chunk ID.
		{
			name:     "empty full refresh",
			threadID: "empty-full-refresh-thread",
			backfill: true,
			expectedState: &types.MetadataState{
				FullRefreshCommittedIDs: []string{"empty-full-refresh-thread"},
				DedupInserts:            &dedupInserts,
			},
		},
		// CDC/incremental positions move without new records, so empty closes still advance the checkpoint.
		{
			name:          "no data",
			threadID:      "cdc-thread",
			existingState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			metadataState: &types.MetadataState{State: `{"lsn":"1/2"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/2"}`},
		},
		// A fresh empty CDC/incremental close creates the first checkpoint.
		{
			name:          "no data without durable metadata",
			threadID:      "new-cdc-thread",
			metadataState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		// An empty close without metadata state has nothing to persist.
		{
			name:          "no data without metadata",
			threadID:      "no-metadata-thread",
			existingState: &types.MetadataState{State: `{"lsn":"1/1"}`},
			expectedState: &types.MetadataState{State: `{"lsn":"1/1"}`},
		},
		// A typed nil inside an interface must not cross the commit boundary, even without data.
		{
			name:          "no data with typed nil metadata",
			threadID:      "typed-nil-no-data-thread",
			typedNilState: true,
			expectedError: "cannot commit parquet CDC or incremental files without metadata state",
		},
		// Data cannot be committed without the matching recovery checkpoint.
		{
			name:          "data without metadata",
			threadID:      "missing-metadata-thread",
			writeRecord:   true,
			expectedError: "cannot commit parquet CDC or incremental files without metadata state",
		},
		// A typed nil inside an interface must not cross the commit boundary.
		{
			name:          "data with typed nil metadata",
			threadID:      "typed-nil-metadata-thread",
			writeRecord:   true,
			typedNilState: true,
			expectedError: "cannot commit parquet CDC or incremental files without metadata state",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, store := testS3Parquet(t, tt.threadID, tt.backfill)
			if tt.existingState != nil {
				testWriteMetadata(t, p, store, tt.existingState)
			}
			if tt.writeRecord {
				require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))
			}

			var metadataState any
			if tt.typedNilState {
				metadataState = (*types.MetadataState)(nil)
			} else if tt.metadataState != nil {
				metadataState = tt.metadataState
			}
			err := p.Close(ctx, metadataState)
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			} else {
				require.NoError(t, err)
			}

			state, readErr := p.readMetadata(ctx)
			require.NoError(t, readErr)
			require.Equal(t, tt.expectedState, state)
			require.Equal(t, tt.expectedFiles, testFinalParquetObjects(p, store))
			require.Empty(t, store.Keys(p.stagingRootPrefix()))
			if p.tempDir != "" {
				require.NoDirExists(t, p.tempDir)
			}
		})
	}
}

func TestCloseCommitsRolledFiles(t *testing.T) {
	ctx := context.Background()
	p, store := testS3Parquet(t, "incremental-thread", false)
	p.maxFileBytes = 1
	p.checkIntervalForRoll = 1

	records := []types.RawRecord{testRawRecord(), testRawRecord(), testRawRecord()}
	require.NoError(t, p.Write(ctx, records))
	require.Len(t, p.pendingDataFiles(), len(records))

	state := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	require.NoError(t, p.Close(ctx, state))

	require.Equal(t, len(records), testFinalParquetObjects(p, store))
	require.Empty(t, store.Keys(p.stagingRootPrefix()))
	metadata, err := p.readMetadata(ctx)
	require.NoError(t, err)
	require.Equal(t, state, metadata)
}

func TestCloseResolvesSharedStagingBeforeUpload(t *testing.T) {
	ctx := context.Background()

	// Unfinished staging from an earlier writer is discarded before the shared prefix is reused.
	t.Run("discards unfinished staging", func(t *testing.T) {
		p, store := testS3Parquet(t, "next-cdc-thread", false)
		store.Put(p.stagingObjectKey("orphan.parquet"), []byte("incomplete"))
		require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))

		state := &types.MetadataState{State: `{"lsn":"1/30"}`}
		require.NoError(t, p.Close(ctx, state))
		require.Nil(t, store.Get(p.store.ObjectKey(p.basePath+"/orphan.parquet")))
		require.Equal(t, 1, testFinalParquetObjects(p, store))
		require.Empty(t, store.Keys(p.stagingRootPrefix()))
	})

	// Finished staging is rolled forward before the next parallel checkpoint is committed.
	t.Run("rolls finished staging forward", func(t *testing.T) {
		p, store := testS3Parquet(t, "reader-2", false)
		previous := &types.MetadataState{ID: "reader-1", State: `{"consumer_group_id":"group","partition_0":10}`}
		finishData, _, err := streamFinishState(previous)
		require.NoError(t, err)
		store.Put(p.stagingObjectKey("reader-1.parquet"), []byte("reader-1"))
		store.Put(p.sharedFinishObjectKey(), finishData)
		require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))

		current := &types.MetadataState{ID: "reader-2", State: `{"consumer_group_id":"group","partition_1":20}`}
		require.NoError(t, p.Close(ctx, current))

		state, err := p.readMetadata(ctx)
		require.NoError(t, err)
		require.Equal(t, "reader-2", state.ID)
		require.Equal(t, map[string]any{
			"consumer_group_id": "group",
			"partition_0":       json.Number("10"),
			"partition_1":       json.Number("20"),
		}, testMetadataStateMap(t, state))
		require.Equal(t, 2, testFinalParquetObjects(p, store))
		require.Empty(t, store.Keys(p.stagingRootPrefix()))
	})
}

func TestCloseRecoveryBoundaries(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name     string
		backfill bool
		fail     func(p *Parquet, store *destinationtest.Bucket)
		// expectCheckpoint is whether the failed close got as far as the table's checkpoint.
		expectCheckpoint bool
		expectCommitted  bool
	}{
		// Upload failures occur before finish.json and remain uncommitted.
		{
			name: "during upload",
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(http.MethodPut, p.stagingObjectKey(p.pendingDataFiles()[0].relativePath))
			},
		},
		// finish.json is the boundary between discard and roll-forward recovery.
		{
			name: "before finish",
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(http.MethodPut, p.sharedFinishObjectKey())
			},
		},
		// Promotion can resume from the remaining staged objects.
		{
			name: "during promotion",
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(destinationtest.Copy, p.stagingObjectKey(p.pendingDataFiles()[0].relativePath))
			},
			expectCommitted: true,
		},
		// A full-refresh chunk counts as committed only once its data is in the table.
		{
			name:     "during promotion of a full refresh",
			backfill: true,
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(destinationtest.Copy, p.stagingObjectKey(p.pendingDataFiles()[0].relativePath))
			},
			expectCommitted: true,
		},
		// A completed promotion can recreate metadata from finish.json.
		{
			name: "during metadata commit",
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(http.MethodPut, p.metadataObjectKey())
			},
			expectCommitted: true,
		},
		// Cleanup failure leaves finish.json available for an idempotent replay.
		{
			name: "during staging cleanup",
			fail: func(p *Parquet, store *destinationtest.Bucket) {
				store.FailNext(http.MethodDelete, p.sharedFinishObjectKey())
			},
			expectCheckpoint: true,
			expectCommitted:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, store := testS3Parquet(t, "incremental-thread", tt.backfill)
			require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))
			tt.fail(p, store)

			expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
			if tt.backfill {
				expected = &types.MetadataState{FullRefreshCommittedIDs: []string{"incremental-thread"}, DedupInserts: new(true)}
			}
			require.Error(t, p.Close(ctx, expected))
			require.Equal(t, tt.expectCheckpoint, store.Get(p.metadataObjectKey()) != nil, "the checkpoint follows the data")

			recovery := testS3ParquetWithStore(t, store, "next-thread", tt.backfill)
			state, err := recovery.load2PCState(ctx)
			require.NoError(t, err)
			require.Empty(t, store.Keys(recovery.stagingRootPrefix()))
			if tt.expectCommitted {
				require.Equal(t, expected, state)
				require.Equal(t, 1, testFinalParquetObjects(recovery, store))
			} else {
				require.Nil(t, state)
				require.Zero(t, testFinalParquetObjects(recovery, store))
			}
		})
	}
}

func TestDeleteStagingPreservesFinishOnFailure(t *testing.T) {
	ctx := context.Background()
	p, store := testS3Parquet(t, "incremental-thread", false)
	prefix := p.currentStagingPrefix()
	dataKey := p.stagingObjectKey("partition/data.parquet")
	finishKey := p.sharedFinishObjectKey()
	store.Put(dataKey, []byte("data"))
	store.Put(finishKey, []byte(`{"state":"checkpoint"}`))
	store.FailNext(http.MethodDelete, dataKey)

	// Failed data cleanup must leave the recovery marker intact.
	require.Error(t, p.deleteStagingPrefix(ctx, prefix))
	require.NotNil(t, store.Get(dataKey))
	require.NotNil(t, store.Get(finishKey))

	require.NoError(t, p.deleteStagingPrefix(ctx, prefix))
	require.Empty(t, store.Keys(prefix))
}

func TestS3OperationsUseConfiguredPrefix(t *testing.T) {
	ctx := context.Background()
	p, store := testS3Parquet(t, "incremental-thread", false)
	setStorePrefix(t, p, "allowed/path")
	require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))

	expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	store.FailNext(destinationtest.Copy, p.stagingObjectKey(p.pendingDataFiles()[0].relativePath))
	require.Error(t, p.Close(ctx, expected))
	testRequirePrefix(t, store, "allowed/path/")

	recovery := testS3ParquetWithStore(t, store, "next-thread", false)
	setStorePrefix(t, recovery, "allowed/path")
	state, err := recovery.load2PCState(ctx)
	require.NoError(t, err)
	require.Equal(t, expected, state)
	require.Equal(t, 1, testFinalParquetObjects(recovery, store))
	testRequirePrefix(t, store, "allowed/path/")
}

// TestCloseCancellationDoesNotStageFiles verifies canceled writers remain private to local temp storage.
func TestCloseCancellationDoesNotStageFiles(t *testing.T) {
	p, store := testS3Parquet(t, "canceled-thread", false)
	p.maxFileBytes = 1
	p.checkIntervalForRoll = 1
	require.NoError(t, p.Write(context.Background(), []types.RawRecord{testRawRecord(), testRawRecord(), testRawRecord()}))
	require.Len(t, p.pendingDataFiles(), 3)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, p.Close(ctx, &types.MetadataState{State: `{"lsn":"1/20"}`}), context.Canceled)

	require.Empty(t, store.Keys(p.stagingRootPrefix()))
	require.Zero(t, testFinalParquetObjects(p, store))
	require.NoDirExists(t, p.tempDir)
}

func TestCommitMetadataMergesParallelKafkaCheckpoints(t *testing.T) {
	ctx := context.Background()
	first, store := testS3Parquet(t, "reader-1", false)
	second := testS3ParquetWithStore(t, store, "reader-2", false)

	require.NoError(t, first.Write(ctx, []types.RawRecord{testRawRecord()}))
	// An offset past 2^53 loses its last digits in a float64.
	require.NoError(t, first.Close(ctx, &types.MetadataState{
		State: `{"consumer_group_id":"group","partition_0":9007199254740993}`,
	}))
	require.NoError(t, second.Write(ctx, []types.RawRecord{testRawRecord()}))
	require.NoError(t, second.Close(ctx, &types.MetadataState{
		State: `{"consumer_group_id":"group","partition_1":20}`,
	}))

	state, err := second.readMetadata(ctx)
	require.NoError(t, err)
	checkpoint := testMetadataStateMap(t, state)
	require.Equal(t, "group", checkpoint["consumer_group_id"])
	require.Equal(t, json.Number("9007199254740993"), checkpoint["partition_0"])
	require.Equal(t, json.Number("20"), checkpoint["partition_1"])
	require.Equal(t, 2, testFinalParquetObjects(second, store))
	require.Empty(t, store.Keys(second.stagingRootPrefix()))
}

func TestDropStreamsRemoves2PCState(t *testing.T) {
	p, store := testS3Parquet(t, "incremental-thread", false)
	setStorePrefix(t, p, "root")
	p.config.S3Endpoint = "storage.googleapis.com"
	p.basePath = filepath.Join(p.stream.GetDestinationDatabase(nil), p.stream.GetDestinationTable())

	tablePrefix := p.store.ObjectKey(p.basePath) + "/"
	store.Put(tablePrefix+"data.parquet", []byte("table-data"))
	store.Put(p.metadataObjectKey(), []byte(`{"state":"checkpoint"}`))
	store.Put(p.stagingObjectKey("staged.parquet"), []byte("staged-data"))
	store.Put(p.sharedFinishObjectKey(), []byte(`{"state":"checkpoint"}`))

	siblingKey := p.store.ObjectKey(p.basePath + "_backup/data.parquet")
	store.Put(siblingKey, []byte("sibling-data"))

	require.NoError(t, p.DropStreams(context.Background(), []types.StreamInterface{p.stream}))
	require.Empty(t, store.Keys(tablePrefix))
	require.Equal(t, []byte("sibling-data"), store.Get(siblingKey))
}

func TestAzureStagingPaths(t *testing.T) {
	p, _ := testAzureParquet(t, "thread", false)
	setStorePrefix(t, p, "root")

	require.Equal(t, "azure", storeKind(p.store))
	require.Equal(t, "root/namespace/table/_olake_2pc/", p.currentStagingPrefix())
	require.Equal(t, "root/namespace/table/_olake_2pc/partition/data.parquet", p.stagingObjectKey("partition/data.parquet"))
	require.Equal(t, "root/namespace/table/_olake_2pc/finish.json", p.sharedFinishObjectKey())
	require.Equal(t, "root/namespace/table/metadata.json", p.metadataObjectKey())
}

func TestAzureOperationsUseConfiguredPrefix(t *testing.T) {
	ctx := context.Background()
	p, store := testAzureParquet(t, "incremental-thread", false)
	setStorePrefix(t, p, "allowed/path")
	require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))

	expected := &types.MetadataState{ID: "incremental-thread", State: `{"cursor":30}`}
	store.FailNext(destinationtest.Copy, p.stagingObjectKey(p.pendingDataFiles()[0].relativePath))
	require.Error(t, p.Close(ctx, expected))
	testRequirePrefix(t, store, "allowed/path/")

	recovery := testAzureParquetWithStore(t, store, "next-thread", false)
	setStorePrefix(t, recovery, "allowed/path")
	state, err := recovery.load2PCState(ctx)
	require.NoError(t, err)
	require.Equal(t, expected, state)
	require.Equal(t, 1, testFinalParquetObjects(recovery, store))
	testRequirePrefix(t, store, "allowed/path/")
}

func TestAzureDropStreamsRemoves2PCState(t *testing.T) {
	p, store := testAzureParquet(t, "incremental-thread", false)
	setStorePrefix(t, p, "root")
	p.basePath = filepath.Join(p.stream.GetDestinationDatabase(nil), p.stream.GetDestinationTable())

	tablePrefix := p.store.ObjectKey(p.basePath) + "/"
	store.Put(tablePrefix+"data.parquet", []byte("table-data"))
	store.Put(p.metadataObjectKey(), []byte(`{"state":"checkpoint"}`))
	store.Put(p.stagingObjectKey("staged.parquet"), []byte("staged-data"))
	store.Put(p.sharedFinishObjectKey(), []byte(`{"state":"checkpoint"}`))

	siblingKey := p.store.ObjectKey(p.basePath + "_backup/data.parquet")
	store.Put(siblingKey, []byte("sibling-data"))

	require.NoError(t, p.DropStreams(context.Background(), []types.StreamInterface{p.stream}))
	require.Empty(t, store.Keys(tablePrefix))
	require.Equal(t, []byte("sibling-data"), store.Get(siblingKey))
}

func TestAzureLoad2PCStateMissingMetadata(t *testing.T) {
	p, _ := testAzureParquet(t, "incremental-thread", false)
	state, err := p.load2PCState(context.Background())
	require.NoError(t, err)
	require.Nil(t, state)
}

func TestLocalCloseKeepsExistingBehavior(t *testing.T) {
	ctx := context.Background()
	localPath := t.TempDir()
	p := &Parquet{config: &Config{Path: localPath}}
	_, state, err := p.Setup(ctx, testConfiguredStream(), nil, &destination.Options{ThreadID: "local-thread"})
	require.NoError(t, err)
	require.Nil(t, state)
	require.NoError(t, p.Write(ctx, []types.RawRecord{testRawRecord()}))
	require.NoError(t, p.Close(ctx, nil))

	require.Equal(t, 1, testLocalParquetFiles(t, filepath.Join(localPath, p.basePath)))
	require.NoFileExists(t, filepath.Join(localPath, p.basePath, parquet2PCMetadataFile))
	require.NoDirExists(t, filepath.Join(localPath, p.basePath, parquet2PCDir))
}

// testS3Parquet is a writer on a MinIO bucket of the test's own.
func testS3Parquet(t *testing.T, threadID string, backfill bool) (*Parquet, *destinationtest.Bucket) {
	t.Helper()
	store := destinationtest.NewS3Bucket(t)
	return testS3ParquetWithStore(t, store, threadID, backfill), store
}

func testS3ParquetWithStore(t *testing.T, store *destinationtest.Bucket, threadID string, backfill bool) *Parquet {
	t.Helper()
	return testParquet(t, s3Config(store), threadID, backfill)
}

// testAzureParquet is a writer on an Azurite container of the test's own.
func testAzureParquet(t *testing.T, threadID string, backfill bool) (*Parquet, *destinationtest.Bucket) {
	t.Helper()
	store := destinationtest.NewAzureContainer(t)
	return testAzureParquetWithStore(t, store, threadID, backfill), store
}

func testAzureParquetWithStore(t *testing.T, store *destinationtest.Bucket, threadID string, backfill bool) *Parquet {
	t.Helper()
	return testParquet(t, azureConfig(store), threadID, backfill)
}

func testParquet(t *testing.T, cfg *Config, threadID string, backfill bool) *Parquet {
	t.Helper()
	cfg.Path = filepath.Join(t.TempDir(), "cache")
	store, err := newObjectStore(cfg)
	require.NoError(t, err)
	return &Parquet{
		config:           cfg,
		options:          &destination.Options{ThreadID: threadID, Backfill: backfill},
		stream:           testConfiguredStream(),
		basePath:         filepath.Join("namespace", "table"),
		partitionedFiles: make(map[string][]*FileMetadata),
		store:            store,
	}
}

func setStorePrefix(t *testing.T, p *Parquet, prefix string) {
	t.Helper()
	switch s := p.store.(type) {
	case *s3store.Store:
		p.config.Prefix = prefix
		p.store = s.WithPrefix(prefix)
	case *azure.Store:
		p.config.AzurePath = prefix
		store, err := newObjectStore(p.config)
		require.NoError(t, err)
		p.store = store
	}
}

func testWriteMetadata(t *testing.T, p *Parquet, store *destinationtest.Bucket, state *types.MetadataState) {
	t.Helper()
	data, err := json.Marshal(state)
	require.NoError(t, err)
	store.Put(p.metadataObjectKey(), data)
}

func testMetadataStateMap(t *testing.T, state *types.MetadataState) map[string]any {
	t.Helper()
	stateString, ok := state.State.(string)
	require.True(t, ok)

	var checkpoint map[string]any
	decoder := json.NewDecoder(strings.NewReader(stateString))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&checkpoint))
	return checkpoint
}

func testRequirePrefix(t *testing.T, store *destinationtest.Bucket, prefix string) {
	t.Helper()
	keys := store.Keys("")
	require.NotEmpty(t, keys)
	for _, key := range keys {
		require.Truef(t, strings.HasPrefix(key, prefix), "S3 key %q is outside configured prefix %q", key, prefix)
	}
}

func testFinalParquetObjects(p *Parquet, store *destinationtest.Bucket) int {
	prefix := p.store.ObjectKey(p.basePath) + "/"
	var count int
	for _, key := range store.Keys(prefix) {
		if strings.Contains(key, "/"+parquet2PCDir+"/") {
			continue
		}
		if filepath.Ext(key) == "."+constants.ParquetFileExt {
			count++
		}
	}
	return count
}

func testLocalParquetFiles(t *testing.T, root string) int {
	t.Helper()
	var count int
	require.NoError(t, filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		require.NoError(t, err)
		if !entry.IsDir() && filepath.Ext(path) == "."+constants.ParquetFileExt {
			count++
		}
		return nil
	}))
	return count
}

func testRawRecord() types.RawRecord {
	return types.CreateRawRecord(
		map[string]any{"id": 1},
		map[string]any{
			constants.OlakeID:        "row-1",
			constants.OlakeTimestamp: time.Now().UTC(),
			constants.OpType:         "r",
		},
		nil,
	)
}

func testConfiguredStream() *types.ConfiguredStream {
	stream := types.NewStream("users", "public", nil)
	stream.UpsertField("id", types.Int64, false, false)
	return &types.ConfiguredStream{
		Stream: stream,
		StreamMetadata: types.StreamMetadata{
			Normalization: new(false),
		},
	}
}
