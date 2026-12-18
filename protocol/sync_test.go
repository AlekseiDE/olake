package protocol

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// classifyStreams logs its skips, which can create ./logs; drop it afterwards
// rather than leaving it in the tree.
func discardStrayLogs(t *testing.T) {
	t.Helper()
	if _, err := os.Stat("logs"); err == nil {
		return // already there before the test; not ours to remove
	}
	t.Cleanup(func() { _ = os.RemoveAll("logs") })
}

// stream is one configured stream in a test catalog. The metadata lives on the catalog's
// selected_streams block, not here: classifyStreams overwrites StreamMetadata from that map.
type stream struct {
	name          string
	mode          types.SyncMode
	normalized    bool
	partitioned   bool
	unselected    bool                // present in streams but absent from selected_streams
	schemaMissing bool                // in selected_streams but absent from streams[]
	filter        *types.FilterConfig // only read when normalized, so it can be made invalid
	updateType    string              // selected_streams update_type; blank as legacy catalogs leave it
	available     []types.UpdateType  // stream's available_update_types; empty on legacy catalogs
	writeModes    []types.WriteMode   // stream's available_write_modes; nil on legacy catalogs
}

// catalogOf builds the two halves classifyStreams reads: the configured streams and the
// selected_streams metadata keyed by namespace.
func catalogOf(streams ...stream) *types.Catalog {
	catalog := &types.Catalog{SelectedStreams: map[string][]types.StreamMetadata{}}
	for _, s := range streams {
		if !s.schemaMissing {
			catalog.Streams = append(catalog.Streams, &types.ConfiguredStream{
				Stream: &types.Stream{Name: s.name, Namespace: "public", SyncMode: s.mode, AvailableUpdateTypes: s.available, AvailableWriteModes: s.writeModes},
			})
		}
		if s.unselected {
			continue
		}
		metadata := types.StreamMetadata{StreamName: s.name, Normalization: new(s.normalized), FilterConfig: s.filter, UpdateType: &s.updateType}
		if s.partitioned {
			metadata.PartitionRegex = "/{now,year}"
		}
		catalog.SelectedStreams["public"] = append(catalog.SelectedStreams["public"], metadata)
	}
	return catalog
}

// TestClassifyStreamsMix covers the counters the two sync events carry. They are counted inside
// classifyStreams so they cannot disagree with the run, which only holds if every counter sits
// past the skip branches: a stream that is not synced must not appear in any of them.
func TestClassifyStreamsMix(t *testing.T) {
	testCases := []struct {
		name            string
		streams         []stream
		destinationType types.DestinationType // empty defaults to iceberg
		expectedMix     types.StreamMix
		expectedCode    string // non-empty: the run fails with this code
	}{
		// each mode lands in its own counter, and an unknown mode falls to full refresh
		{
			name: "one stream per sync mode",
			streams: []stream{
				{name: "a", mode: types.FULLREFRESH},
				{name: "b", mode: types.INCREMENTAL},
				{name: "c", mode: types.CDC},
				{name: "d", mode: types.STRICTCDC},
			},
			expectedMix: types.StreamMix{FullRefresh: 1, Incremental: 1, CDC: 1, StrictCDC: 1, Selected: 4},
		},
		// CDC and STRICTCDC share one read path; telemetry must still tell them apart
		{
			name: "cdc and strict cdc are counted separately",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.CDC},
				{name: "c", mode: types.STRICTCDC},
			},
			expectedMix: types.StreamMix{CDC: 2, StrictCDC: 1, Selected: 3},
		},
		// normalization and partitioning cut across sync mode rather than replacing it
		{
			name: "normalized and partitioned are independent of mode",
			streams: []stream{
				{name: "a", mode: types.FULLREFRESH, normalized: true},
				{name: "b", mode: types.CDC, partitioned: true},
				{name: "c", mode: types.INCREMENTAL, normalized: true, partitioned: true},
			},
			expectedMix: types.StreamMix{
				FullRefresh: 1, CDC: 1, Incremental: 1,
				Selected: 3, Normalized: 2, Partitioned: 2,
			},
		},
		// selected but missing from streams[] is never visited, so it reaches no counter
		{
			name: "selected streams missing from streams[] are not counted",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.FULLREFRESH, schemaMissing: true},
			},
			expectedMix: types.StreamMix{CDC: 1, Selected: 1},
		},
		// a stream missing from selected_streams is never synced, so it reaches no counter
		{
			name: "unselected streams are not counted",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.FULLREFRESH, unselected: true},
				{name: "c", mode: types.INCREMENTAL, unselected: true},
			},
			expectedMix: types.StreamMix{CDC: 1, Selected: 1},
		},
		// nor does one skipped later, for a filter that cannot be applied
		{
			name: "streams skipped for an invalid filter are not counted",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{
					name: "b", mode: types.FULLREFRESH, normalized: true,
					filter: &types.FilterConfig{Conditions: []types.FilterCondition{{Column: ""}}},
				},
				{
					name: "c", mode: types.INCREMENTAL, normalized: true,
					filter: &types.FilterConfig{Conditions: []types.FilterCondition{
						{Column: "x"}, {Column: "y"}, {Column: "z"},
					}},
				},
			},
			expectedMix: types.StreamMix{CDC: 1, Selected: 1},
		},
		// a legacy catalog without the list still defaults to equality
		{
			name: "streams with an offered or legacy update type are counted",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "d", mode: types.CDC, updateType: "pos", available: []types.UpdateType{types.UpdateTypePosition}},
			},
			expectedMix: types.StreamMix{CDC: 2, Selected: 2, StreamWithPosUpdateType: 1},
		},
		// discover clears update_type the target engines cannot read; the run fails until one is chosen
		{
			name: "an unset update type fails the run",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.CDC, available: []types.UpdateType{types.UpdateTypePosition}},
			},
			expectedCode: codeUpdateTypeInvalid,
		},
		// preserve_toast_values allows only upsert and parquet only appends, so the run fails
		{
			name: "a write mode the stream does not offer fails the run",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.CDC, writeModes: []types.WriteMode{types.WriteModeUpsert}},
			},
			destinationType: types.Parquet,
			expectedCode:    "catalog.write_mode_not_available",
		},
		// parquet writes no deletes, so the same streams are all synced there
		{
			name: "parquet syncs streams with an unset or unreadable update type",
			streams: []stream{
				{name: "a", mode: types.CDC},
				{name: "b", mode: types.CDC, available: []types.UpdateType{types.UpdateTypePosition}},
				{name: "c", mode: types.CDC, updateType: "eq", available: []types.UpdateType{types.UpdateTypePosition}},
			},
			destinationType: types.Parquet,
			expectedMix:     types.StreamMix{CDC: 3, Selected: 3},
		},
		// with nothing left to sync there is no mix to report, and the run fails before the
		// sync events are sent rather than reporting a run of zero streams
		{
			name:         "no stream survives selection",
			streams:      []stream{{name: "a", mode: types.CDC, unselected: true}},
			expectedCode: codeNoValidStreams,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			discardStrayLogs(t)

			destinationType := utils.Ternary(tc.destinationType == "", types.Iceberg, tc.destinationType).(types.DestinationType)
			got, err := classifyStreams(catalogOf(tc.streams...), nil, &types.State{}, destinationType)
			if tc.expectedCode != "" {
				require.Error(t, err)
				assert.Nil(t, got)

				failure := errs.From(errs.Classify(err))
				assert.Equal(t, errs.ConfigInvalid, failure.Category)
				assert.Equal(t, tc.expectedCode, failure.Code)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.expectedMix, got.Mix)

			// the property the payload is read on: every synced stream is in exactly one
			// mode counter, so the four of them account for Selected and nothing else.
			assert.Equal(t, got.Mix.Selected, got.Mix.FullRefresh+got.Mix.Incremental+got.Mix.CDC+got.Mix.StrictCDC,
				"the sync-mode counters must sum to selected_streams_count")
			assert.Equal(t, len(got.SelectedStreams), got.Mix.Selected,
				"selected_streams_count must match the streams the sync was handed")
		})
	}
}

func TestSyncCmd(t *testing.T) {
	refused := errors.New("dial tcp 10.0.0.1:5432: connection refused")
	readErr := errors.New("canceling statement due to conflict with recovery")
	// a run from an older release finished db.a's backfill and saved its cursor at 10
	const resumedState = `{"type":"STREAM","version":3,"streams":[{"stream":"a","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"updated":10}}]}`
	selectedA := types.StreamMetadata{StreamName: "a", SyncMode: types.INCREMENTAL, CursorField: "updated"}
	selectedB := types.StreamMetadata{StreamName: "b", SyncMode: types.FULLREFRESH}
	dropRefused := errors.New("drop table refused: permission denied")
	normalized := true
	// filteredA is db.a selected with a filter_config, which applies only to a normalized stream
	filteredA := func(column string, value any) types.StreamMetadata {
		filtered := selectedA
		filtered.Normalization = &normalized
		filtered.FilterConfig = &types.FilterConfig{Conditions: []types.FilterCondition{{Column: column, Operator: ">", Value: value}}}
		return filtered
	}
	legacyFilteredA := selectedA
	legacyFilteredA.Filter = "updated >"
	// the source still has both tables, but db.a can no longer be read incrementally
	fullRefreshOnlyA := commandTestStreams()
	fullRefreshOnlyA[0].SupportedSyncModes = types.NewSet(types.FULLREFRESH)

	testCases := []struct {
		name     string
		selected []types.StreamMetadata
		// stateJSON is passed as --state when set
		stateJSON       string
		omitDestination bool
		omitCatalog     bool
		// config and destination replace the --config and --destination files' content when set
		config      any
		destination any
		// args are flags passed after the default ones
		args []string
		// sourceStreams replace the source's tables when set
		sourceStreams []*types.Stream
		setupErr      error
		checkErr      error
		readErr       error
		dropErr       error
		wantErr       string
		wantErrCode   string
		wantRows      map[string][]string
		wantDropped   []string
		// wantVersion and wantCursors are the saved state file's version and each stream's cursor
		wantVersion int
		wantCursors map[string]string
	}{
		{
			name:     "a first sync backfills, reads the changes and saves the cursor at the latest state version",
			selected: []types.StreamMetadata{selectedA, selectedB},
			wantRows: map[string][]string{
				"db.a": {"1/r", "2/r", "3/u"},
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
			wantVersion: constants.LatestStateVersion,
			wantCursors: map[string]string{"db.a": "15"},
		},
		{
			name:      "a resumed sync reads only the changes and keeps the state file's version",
			selected:  []types.StreamMetadata{selectedA},
			stateJSON: resumedState,
			wantRows: map[string][]string{
				"db.a": {"3/u"},
			},
			wantVersion: 3,
			wantCursors: map[string]string{"db.a": "15"},
		},
		{
			name:        "a failed read keeps the saved cursor",
			selected:    []types.StreamMetadata{selectedA},
			stateJSON:   resumedState,
			readErr:     readErr,
			wantErr:     "error occurred while reading records",
			wantRows:    map[string][]string{},
			wantVersion: 3,
			wantCursors: map[string]string{"db.a": "10"},
		},
		{
			name:     "a destination that fails its check stops the sync before any read",
			selected: []types.StreamMetadata{selectedA},
			checkErr: refused,
			wantErr:  "failed to test destination: " + refused.Error(),
			wantRows: map[string][]string{},
		},
		{
			name:     "a source that cannot connect fails the sync",
			selected: []types.StreamMetadata{selectedA},
			setupErr: refused,
			wantErr:  refused.Error(),
			wantRows: map[string][]string{},
		},
		{
			name:            "a sync without a destination fails",
			selected:        []types.StreamMetadata{selectedA},
			omitDestination: true,
			wantErr:         "--destination not passed",
			wantErrCode:     "config.flag_missing",
			wantRows:        map[string][]string{},
		},
		{
			name:        "a sync without a catalog fails",
			omitCatalog: true,
			wantErr:     "--streams or --available-streams and --selected-streams not passed",
			wantErrCode: "config.flag_missing",
			wantRows:    map[string][]string{},
		},
		{
			name:        "an empty --config fails",
			selected:    []types.StreamMetadata{selectedA},
			args:        []string{"--config="},
			wantErr:     "--config not passed",
			wantErrCode: "config.flag_missing",
			wantRows:    map[string][]string{},
		},
		{
			name:        "a source config that is not JSON fails before connecting",
			selected:    []types.StreamMetadata{selectedA},
			config:      "{host",
			setupErr:    refused,
			wantErr:     "failed to unmarshal file",
			wantErrCode: "config.malformed_json",
			wantRows:    map[string][]string{},
		},
		{
			name:        "a destination config that is not JSON fails before connecting",
			selected:    []types.StreamMetadata{selectedA},
			destination: "{type",
			setupErr:    refused,
			wantErr:     "failed to unmarshal file",
			wantErrCode: "config.malformed_json",
			wantRows:    map[string][]string{},
		},
		{
			name:        "a state file that does not decode fails before connecting and is left as it was",
			selected:    []types.StreamMetadata{selectedA},
			stateJSON:   `{"type":5}`,
			setupErr:    refused,
			wantErr:     "failed to unmarshal file",
			wantErrCode: "config.malformed_json",
			wantRows:    map[string][]string{},
			wantCursors: map[string]string{},
		},
		{
			name:        "a streams file that does not exist fails before connecting",
			omitCatalog: true,
			args:        []string{"--streams", "missing/streams.json"},
			setupErr:    refused,
			wantErr:     "missing/streams.json",
			wantErrCode: "config.file_unreadable",
			wantRows:    map[string][]string{},
		},
		{
			name:        "a catalog that selects none of its streams fails",
			selected:    []types.StreamMetadata{{StreamName: "gone", SyncMode: types.FULLREFRESH}},
			wantErr:     "no valid streams found in catalog",
			wantErrCode: "catalog.no_valid_streams",
			wantRows:    map[string][]string{},
		},
		{
			name:        "a destination that cannot drop a full refresh stream's table fails the sync before any read",
			selected:    []types.StreamMetadata{selectedB},
			dropErr:     dropRefused,
			wantErr:     "failed to clear destination: failed to drop streams: " + dropRefused.Error(),
			wantRows:    map[string][]string{},
			wantDropped: []string{"db.b"},
		},
		{
			name:     "--discover-schema checks the configured streams against the source, then syncs them",
			selected: []types.StreamMetadata{selectedA, selectedB},
			args:     []string{"--discover-schema"},
			wantRows: map[string][]string{
				"db.a": {"1/r", "2/r", "3/u"},
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
			wantVersion: constants.LatestStateVersion,
			wantCursors: map[string]string{"db.a": "15"},
		},
		{
			name:          "--discover-schema skips a stream the source no longer has",
			selected:      []types.StreamMetadata{selectedA, selectedB},
			args:          []string{"--discover-schema"},
			sourceStreams: commandTestStreams()[:1],
			wantRows: map[string][]string{
				"db.a": {"1/r", "2/r", "3/u"},
			},
			wantVersion: constants.LatestStateVersion,
			wantCursors: map[string]string{"db.a": "15"},
		},
		{
			name:          "--discover-schema skips a stream whose sync mode the source no longer supports",
			selected:      []types.StreamMetadata{selectedA, selectedB},
			args:          []string{"--discover-schema"},
			sourceStreams: fullRefreshOnlyA,
			wantRows: map[string][]string{
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
		},
		{
			name:     "a stream whose legacy filter does not parse is skipped",
			selected: []types.StreamMetadata{legacyFilteredA, selectedB},
			wantRows: map[string][]string{
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
		},
		{
			name:     "a stream whose filter names a column it lacks is skipped",
			selected: []types.StreamMetadata{filteredA("missing", 1), selectedB},
			wantRows: map[string][]string{
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
		},
		{
			name:     "a stream whose filter value does not fit the column's type is skipped",
			selected: []types.StreamMetadata{filteredA("updated", "soon"), selectedB},
			wantRows: map[string][]string{
				"db.b": {"7/r"},
			},
			wantDropped: []string{"db.b"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configDir := t.TempDir()
			tables := &commandTestTables{checkErr: tc.checkErr, dropErr: tc.dropErr}
			registerCommandTestDestination(t, tables)
			config, destinationFile := any(map[string]any{"host": "db.internal"}), any(map[string]any{"type": commandTestDestination})
			if tc.config != nil {
				config = tc.config
			}
			if tc.destination != nil {
				destinationFile = tc.destination
			}
			args := []string{"sync", "--config", writeTestFile(t, configDir, "config.json", config)}
			if !tc.omitDestination {
				args = append(args, "--destination", writeTestFile(t, configDir, "destination.json", destinationFile))
			}
			if !tc.omitCatalog {
				catalog := &types.Catalog{SelectedStreams: map[string][]types.StreamMetadata{"db": tc.selected}}
				for _, stream := range commandTestStreams() {
					catalog.Streams = append(catalog.Streams, stream.Wrap(0))
				}
				available, selected := filepath.Join(configDir, "available_streams.json"), filepath.Join(configDir, "selected_streams.json")
				require.NoError(t, catalog.WriteSplitToFiles(available, selected))
				args = append(args, "--available-streams", available, "--selected-streams", selected)
			}
			if tc.stateJSON != "" {
				args = append(args, "--state", writeTestFile(t, configDir, "state.json", tc.stateJSON))
			}
			args = append(args, tc.args...)
			source := &commandTestSource{
				setupErr: tc.setupErr,
				streams:  commandTestStreams(),
				rows: map[string][]map[string]any{
					"db.a": {{"id": int64(1), "updated": int64(5)}, {"id": int64(2), "updated": int64(12)}},
					"db.b": {{"id": int64(7)}},
				},
				maxCursor: int64(12),
				changes:   map[string][]map[string]any{"db.a": {{"id": int64(3), "updated": int64(15)}}},
				readErr:   tc.readErr,
			}
			if tc.sourceStreams != nil {
				source.streams = tc.sourceStreams
			}

			err := runCLI(t, source, configDir, args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrCode != "" {
					assert.Equal(t, tc.wantErrCode, errs.From(err).Code)
				}
			} else {
				require.NoError(t, err)
			}
			committed := map[string][]string{}
			for _, streamID := range []string{"db.a", "db.b"} {
				if rows := tables.rowsOf(streamID); rows != nil {
					committed[streamID] = rows
				}
			}
			assert.Equal(t, tc.wantRows, committed)
			assert.Equal(t, tc.wantDropped, tables.dropped)
			saved := readSavedState(t, configDir)
			if tc.wantCursors == nil {
				assert.Nil(t, saved, "no state saved")
				return
			}
			require.NotNil(t, saved)
			assert.Equal(t, tc.wantVersion, saved.Version)
			assert.Equal(t, tc.wantCursors, saved.cursors("updated"))
		})
	}
}
