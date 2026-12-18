package abstract

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/destination"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/logger"
)

// RunChangeStream orchestrates the CDC sync process:
// 1. Pre-CDC: Initialize driver-specific CDC state
// 2. Backfill: Load historical data for streams that need it
// 3. CDC: Start change data capture based on execution mode:
//   - Sequential: Process streams one at a time after all backfills complete
//   - Parallel: Process all streams simultaneously after all backfills complete
//   - Concurrent: Start each stream's CDC immediately after its backfill completes (can overlap)
func (a *AbstractDriver) RunChangeStream(mainCtx context.Context, pool *destination.WriterPool, streams ...types.StreamInterface) error {
	// run pre cdc of drivers
	if err := a.driver.PreCDC(mainCtx, streams); err != nil {
		return fmt.Errorf("failed in pre cdc run for driver[%s]: %w", a.driver.Type(), err)
	}

	isSequentialMode, isParallelMode, isConcurrentMode := a.driver.ChangeStreamConfig()

	// backfillCompletionChannel coordinates backfill completion:
	// - Streams with completed backfills or STRICTCDC mode signal immediately
	// - Other streams signal after their backfill completes
	// - waitForBackfillCompletion waits for all signals before starting CDC
	backfillCompletionChannel := make(chan string, len(streams))
	defer close(backfillCompletionChannel)
	err := utils.ForEach(streams, func(stream types.StreamInterface) error {
		isStrictCDC := stream.GetSyncMode() == types.STRICTCDC
		if a.state.HasCompletedBackfill(stream.Self()) || isStrictCDC {
			logger.Infof("backfill %s for stream[%s], skipping", utils.Ternary(isStrictCDC, "not enabled", "completed").(string), stream.ID())
			backfillCompletionChannel <- stream.ID()
		} else {
			err := a.Backfill(mainCtx, backfillCompletionChannel, pool, stream)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("%w: failed to run backfill: %w", constants.ErrNonRetryable, err)
	}

	// Wait for all backfill processes to complete
	err = a.waitForBackfillCompletion(mainCtx, backfillCompletionChannel, streams, func(streamID string) error {
		// Start CDC stream immediately after backfill completes (concurrent mode)
		if isConcurrentMode {
			a.GlobalConnGroup.AddWithRetry(a.driver.MaxRetries(), func(connGroupCtx context.Context) error {
				streamIndex, _ := utils.ArrayContains(streams, func(s types.StreamInterface) bool { return s.ID() == streamID })
				// a concurrent change stream reads only its own stream, so it gets only that stream's writer;
				// writers for the other streams would commit this stream's position into their tables
				return a.streamChanges(connGroupCtx, pool, streamIndex, streams[streamIndex:streamIndex+1])
			})
		} else {
			// In sequential/parallel modes, track completion but don't start CDC yet
			// CDC will be started later based on the execution mode
			a.state.SetGlobal(nil, streamID)
		}
		return nil
	})
	if err != nil {
		if err == constants.ErrGlobalContextGroup {
			// err will be captured in err group block statement
			return nil
		}
		return fmt.Errorf("failed to process cdc streams: %w", err)
	}

	// TODO: cdc will not start until backfill get finished, need to study alternate ways (watermarking used by debezium) to do cdc sync parallelly to reduce backpressure on db

	if isParallelMode {
		// reset the global connection group
		a.GlobalConnGroup = utils.NewCGroupWithLimit(mainCtx, a.driver.MaxConnections())
		utils.ConcurrentInGroupWithRetry(a.GlobalConnGroup, make([]int, a.driver.MaxConnections()), a.driver.MaxRetries(), func(ctx context.Context, streamIndex int, _ int) error {
			return a.streamChanges(ctx, pool, streamIndex, streams)
		})
		return nil
	} else if isSequentialMode {
		a.GlobalConnGroup.AddWithRetry(a.driver.MaxRetries(), func(connGroupCtx context.Context) error {
			return a.streamChanges(connGroupCtx, pool, 0, streams)
		})
	}
	return nil
}

// streamChanges processes CDC changes for a stream identified by streamIndex.
// The streamIndex is passed to the driver to identify which stream to monitor.
// Note: The meaning of streamIndex varies by driver implementation:
//   - For MongoDB: index into the streams array
//   - For Kafka: reader ID
//   - For Postgres: ignored (uses global replication slot)
func (a *AbstractDriver) streamChanges(mainCtx context.Context, pool *destination.WriterPool, streamIndex int, streams []types.StreamInterface) (err error) {
	filterDataBySelectedColumnsFns := make(map[string]func(map[string]interface{}) map[string]interface{})

	// create cdc context, so that main context not affected if cdc retries
	cdcCtx, cdcCtxCancel := context.WithCancel(mainCtx)
	defer cdcCtxCancel()

	defer func() {
		if postCDCErr := a.driver.PostCDC(cdcCtx, streamIndex); postCDCErr != nil {
			err = utils.Ternary(err == nil, fmt.Errorf("post cdc error: %w", postCDCErr), fmt.Errorf("%w: post cdc error: %w", err, postCDCErr)).(error)
		}
	}()

	var finalMetadataState any
	clearDedup := false
	writers := make(map[string]*destination.WriterThread)
	allWriters := make(map[string]*destination.WriterThread)
	snapWriters := make(map[string]*destination.WriterThread)
	snapStreams := make(map[string]types.StreamInterface)
	skipPrimary := make(map[string]bool)
	skipSnapshot := make(map[string]bool)
	metadataStates := make(map[string]any)
	// true (default) → overlap window open, inserts emit "i" (equality delete + write).
	// false          → steady-state, inserts emit "c" (write only).
	dedupInserts := make(map[string]bool, len(streams))
	snapDedupInserts := make(map[string]bool)

	keepDeletesThroughFilter := slices.Contains(constants.CDCKeepDeletesThroughFilterDrivers, constants.DriverType(a.driver.Type()))
	for _, stream := range streams {
		threadID := generateThreadID(stream.ID(), "")
		w, writerMeta, createErr := pool.NewWriter(cdcCtx, stream, destination.WithThreadID(threadID), destination.WithApplyFilter(true), destination.WithKeepDeletesThroughFilter(keepDeletesThroughFilter))
		if createErr != nil {
			return fmt.Errorf("failed to create CDC writer for stream %s: %w", stream.ID(), createErr)
		}
		writers[stream.ID()] = w
		allWriters[stream.ID()] = w
		var writerMetaState any

		dedupInserts[stream.ID()] = true
		if writerMeta != nil {
			writerMetaState = writerMeta.State
			if writerMeta.DedupInserts != nil {
				dedupInserts[stream.ID()] = *writerMeta.DedupInserts
			}
		}

		if cs := stream.Self(); cs != nil && cs.HasSnapshotTarget() {
			snapStream := cs.SnapshotStream()
			snapThreadID := threadID + "_snapshot"
			sw, snapMeta, snapCreateErr := pool.NewWriter(cdcCtx, snapStream, destination.WithThreadID(snapThreadID), destination.WithDisableStats(true), destination.WithApplyFilter(true), destination.WithKeepDeletesThroughFilter(keepDeletesThroughFilter))
			if snapCreateErr != nil {
				return fmt.Errorf("failed to create CDC snapshot writer for stream %s: %w", stream.ID(), snapCreateErr)
			}
			snapWriters[stream.ID()] = sw
			snapStreams[stream.ID()] = snapStream
			allWriters[stream.ID()+types.SnapshotWriterKeySuffix] = sw

			var snapMetaState any
			snapDedupInserts[stream.ID()] = true
			if snapMeta != nil {
				snapMetaState = snapMeta.State
				if snapMeta.DedupInserts != nil {
					snapDedupInserts[stream.ID()] = *snapMeta.DedupInserts
				}
			}

			if equalMetadataStates(writerMetaState, snapMetaState) {
				metadataStates[stream.ID()] = writerMetaState
			} else {
				var savedGlobal *types.GlobalState
				if a.state != nil {
					savedGlobal = a.state.GetGlobal()
				}
				switch {
				case !isEmptyMetadataState(writerMetaState) && (isEmptyMetadataState(snapMetaState) || matchesSavedGlobalState(snapMetaState, savedGlobal)):
					// Primary already committed the previous sync window; replay only into the lagging snapshot table.
					metadataStates[stream.ID()] = snapMetaState
					metadataStates[stream.ID()+types.SnapshotWriterKeySuffix] = writerMetaState
					skipPrimary[stream.ID()] = true
				case !isEmptyMetadataState(snapMetaState) && (isEmptyMetadataState(writerMetaState) || matchesSavedGlobalState(writerMetaState, savedGlobal)):
					// Snapshot already committed the previous sync window; replay only into the lagging history table.
					metadataStates[stream.ID()] = writerMetaState
					metadataStates[stream.ID()+types.SnapshotWriterKeySuffix] = snapMetaState
					skipSnapshot[stream.ID()] = true
				default:
					metadataStates[stream.ID()] = writerMetaState
				}
			}
		} else {
			metadataStates[stream.ID()] = writerMetaState
		}
	}

	// each writer close is a final flush and a commit to its own table; run up to max_threads of them
	// at once, the same bound backfill uses for its chunk writers
	defer handleWriterCleanup(cdcCtx, cdcCtxCancel, &err, cdcWriters{writers: allWriters, closeLimit: a.driver.MaxConnections()}, "", &finalMetadataState, &clearDedup)

	finalMetadataState, err = a.driver.StreamChanges(cdcCtx, streamIndex, metadataStates, func(ctx context.Context, change CDCChange) error {
		streamID := change.Stream.ID()
		writer := writers[streamID]
		snapWriter := snapWriters[streamID]
		writePrimary := !skipPrimary[streamID]
		writeSnapshot := snapWriter != nil && !skipSnapshot[streamID]
		if !writePrimary && !writeSnapshot {
			return nil
		}

		var olakeID string
		if change.Kind == "truncate" {
			olakeID = truncateOlakeID(change)
		} else {
			olakeID = utils.GetKeysHash(change.Data, change.Stream.GetStream().SourceDefinedPrimaryKey.Array()...)
		}
		now := time.Now().UTC()

		filterDataBySelectedColumnsFn, exists := filterDataBySelectedColumnsFns[streamID]
		if !exists {
			filterDataBySelectedColumnsFn = change.Stream.RetainSelectedColumns()
			filterDataBySelectedColumnsFns[streamID] = filterDataBySelectedColumnsFn
		}
		filteredData := filterDataBySelectedColumnsFn(change.Data)

		// Snapshot data must be cloned before pushing to primary, since FlattenAndCleanData
		// mutates record.Data in place concurrently on each writer's flush goroutine.
		var snapData map[string]any
		if writePrimary && writeSnapshot {
			snapData = maps.Clone(filteredData)
		} else if writeSnapshot {
			snapData = filteredData
		}

		if writePrimary {
			olakeColumns := map[string]any{
				constants.OlakeID:        olakeID,
				constants.OpType:         mapChangeKindToOperationType(change.Kind, dedupInserts[streamID], change.Stream),
				constants.CdcTimestamp:   change.Timestamp,
				constants.OlakeTimestamp: now,
			}
			maps.Copy(olakeColumns, change.ExtraColumns)
			if err := writer.Push(ctx, types.CreateRawRecord(filteredData, olakeColumns, change.UnavailableColumns), change.Bytes); err != nil {
				return err
			}
		}

		if writeSnapshot {
			snapOlakeColumns := map[string]any{
				constants.OlakeID:        olakeID,
				constants.OpType:         mapChangeKindToOperationType(change.Kind, snapDedupInserts[streamID], snapStreams[streamID]),
				constants.CdcTimestamp:   change.Timestamp,
				constants.OlakeTimestamp: now,
			}
			maps.Copy(snapOlakeColumns, change.ExtraColumns)
			var unavailable []string
			if writePrimary && len(change.UnavailableColumns) > 0 {
				unavailable = slices.Clone(change.UnavailableColumns)
			} else {
				unavailable = change.UnavailableColumns
			}
			if err := snapWriter.Push(ctx, types.CreateRawRecord(snapData, snapOlakeColumns, unavailable), 0); err != nil {
				return err
			}
		}

		return nil
	})

	return err
}

func equalMetadataStates(a, b any) bool {
	if isEmptyMetadataState(a) && isEmptyMetadataState(b) {
		return true
	}
	return reflect.DeepEqual(a, b)
}

func isEmptyMetadataState(v any) bool {
	if v == nil {
		return true
	}
	if s, ok := v.(string); ok {
		return strings.TrimSpace(s) == ""
	}
	return false
}

// matchesSavedGlobalState reports whether a table's committed 2PC metadata state equals the
// source's last saved global state (comparing both directly and against a nested "state" object,
// as used by MySQLGlobalState).
func matchesSavedGlobalState(rawMetaState any, savedGlobal *types.GlobalState) bool {
	if savedGlobal == nil || savedGlobal.State == nil {
		return false
	}
	metaStr, ok := rawMetaState.(string)
	if !ok || strings.TrimSpace(metaStr) == "" {
		return false
	}
	var metaObj any
	if err := json.Unmarshal([]byte(metaStr), &metaObj); err != nil {
		return false
	}
	globalBytes, err := json.Marshal(savedGlobal.State)
	if err != nil {
		return false
	}
	var globalObj any
	if err := json.Unmarshal(globalBytes, &globalObj); err != nil {
		return false
	}
	if reflect.DeepEqual(metaObj, globalObj) {
		return true
	}
	if globalMap, ok := globalObj.(map[string]any); ok {
		if nested, exists := globalMap["state"]; exists && reflect.DeepEqual(metaObj, nested) {
			return true
		}
	}
	return false
}

// truncateOlakeID builds a deterministic synthetic _olake_id for a CDC TRUNCATE marker row
// so it never collides with business PK hashes and stays identical on crash-recovery replays.
func truncateOlakeID(change CDCChange) string {
	var b strings.Builder
	b.WriteString("truncate|")
	b.WriteString(change.Stream.ID())
	b.WriteByte('|')
	fmt.Fprintf(&b, "%d", change.Timestamp.UTC().UnixNano())
	for _, k := range slices.Sorted(maps.Keys(change.ExtraColumns)) {
		b.WriteByte('|')
		b.WriteString(k)
		b.WriteByte('=')
		fmt.Fprintf(&b, "%v", change.ExtraColumns[k])
	}
	sum := sha256.Sum256([]byte(b.String()))
	return fmt.Sprintf("truncate:%x", sum[:12])
}

// mapChangeKindToOperationType returns the _op_type string for a CDC change.
// Inserts emit "i" during the backfill overlap window (dedupInserts=true) and "c" otherwise.
func mapChangeKindToOperationType(kind string, dedupInserts bool, stream types.StreamInterface) string {
	switch kind {
	case "delete":
		return "d"
	case "truncate":
		return "t"
	}
	if stream.ResolveUpsertOp() {
		return "u"
	}
	switch kind {
	case "update":
		return "u"
	default:
		if dedupInserts {
			return "i"
		}
		return "c"
	}
}
