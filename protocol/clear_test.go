package protocol

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClearCmd(t *testing.T) {
	dropErr := errors.New("table is locked")
	// db.a and db.b both hold a cursor; only db.a is selected for clearing
	const savedState = `{"type":"STREAM","version":3,"streams":[` +
		`{"stream":"a","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"updated":10}},` +
		`{"stream":"b","namespace":"db","sync_mode":"incremental","state":{"chunks":[],"updated":99}}]}`

	testCases := []struct {
		name string
		// stateJSON is passed as --state when set
		stateJSON string
		// missingState passes --state naming a file that does not exist
		missingState bool
		// missingDestination passes --destination naming a file that does not exist
		missingDestination bool
		omitDestination    bool
		omitCatalog        bool
		// selectNone writes a catalog that selects no stream
		selectNone bool
		// garbledSelection writes a selected_streams file that is not JSON
		garbledSelection bool
		dropErr          error
		wantErr          string
		wantErrCode      string
		wantDropped      []string
		// wantCursors are the cursors the state file holds after the run, nil for no state file
		wantCursors map[string]string
	}{
		{
			name:        "clearing drops the selected streams' tables and state and keeps the rest",
			stateJSON:   savedState,
			wantDropped: []string{"db.a"},
			wantCursors: map[string]string{"db.b": "99"},
		},
		{
			name:        "a failed drop keeps the state file as it was",
			stateJSON:   savedState,
			dropErr:     dropErr,
			wantErr:     "failed to clear destination: failed to drop streams: " + dropErr.Error(),
			wantDropped: []string{"db.a"},
			wantCursors: map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:        "clearing without a state file drops the tables and saves no state",
			wantDropped: []string{"db.a"},
		},
		{
			name:            "clearing without a destination fails",
			stateJSON:       savedState,
			omitDestination: true,
			wantErr:         "--destination not passed",
			wantErrCode:     "config.flag_missing",
			wantCursors:     map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:        "clearing without a catalog fails",
			stateJSON:   savedState,
			omitCatalog: true,
			wantErr:     "--streams or --available-streams and --selected-streams not passed",
			wantErrCode: "config.flag_missing",
			wantCursors: map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:         "a state file that does not exist fails before anything is dropped",
			missingState: true,
			wantErr:      "does not exist",
			wantErrCode:  "config.file_unreadable",
		},
		{
			name:               "a destination config that does not exist fails before anything is dropped",
			stateJSON:          savedState,
			missingDestination: true,
			wantErr:            "does not exist",
			wantErrCode:        "config.file_unreadable",
			wantCursors:        map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:             "a selection that is not JSON fails before anything is dropped",
			stateJSON:        savedState,
			garbledSelection: true,
			wantErr:          "failed to read selected_streams",
			wantErrCode:      "config.malformed_json",
			wantCursors:      map[string]string{"db.a": "10", "db.b": "99"},
		},
		{
			name:        "with no stream selected the command fails, and nothing is dropped",
			stateJSON:   savedState,
			selectNone:  true,
			wantErr:     "failed to get selected streams for clearing",
			wantCursors: map[string]string{"db.a": "10", "db.b": "99"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configDir := t.TempDir()
			tables := &commandTestTables{dropErr: tc.dropErr}
			registerCommandTestDestination(t, tables)
			args := []string{"clear-destination"}
			if !tc.omitDestination {
				destinationFile := filepath.Join(configDir, "missing_destination.json")
				if !tc.missingDestination {
					destinationFile = writeTestFile(t, configDir, "destination.json", map[string]any{"type": commandTestDestination})
				}
				args = append(args, "--destination", destinationFile)
			}
			if !tc.omitCatalog {
				selection := map[string][]types.StreamMetadata{"db": {{StreamName: "a", SyncMode: types.INCREMENTAL, CursorField: "updated"}}}
				if tc.selectNone {
					selection = map[string][]types.StreamMetadata{}
				}
				catalog := &types.Catalog{SelectedStreams: selection}
				for _, stream := range commandTestStreams() {
					catalog.Streams = append(catalog.Streams, stream.Wrap(0))
				}
				available, selected := filepath.Join(configDir, "available_streams.json"), filepath.Join(configDir, "selected_streams.json")
				require.NoError(t, catalog.WriteSplitToFiles(available, selected))
				if tc.garbledSelection {
					writeTestFile(t, configDir, "selected_streams.json", "not json")
				}
				args = append(args, "--available-streams", available, "--selected-streams", selected)
			}
			if tc.stateJSON != "" {
				args = append(args, "--state", writeTestFile(t, configDir, "state.json", tc.stateJSON))
			}
			if tc.missingState {
				args = append(args, "--state", filepath.Join(configDir, "missing_state.json"))
			}

			err := runCLI(t, &commandTestSource{streams: commandTestStreams()}, configDir, args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrCode != "" {
					assert.Equal(t, tc.wantErrCode, errs.From(err).Code)
				}
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantDropped, tables.dropped)
			assert.Equal(t, tc.wantCursors, readSavedState(t, configDir).cursors("updated"))
		})
	}
}
