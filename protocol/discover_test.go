package protocol

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDiscoverCmd(t *testing.T) {
	refused := errors.New("dial tcp 10.0.0.1:5432: connection refused")
	notToConnect := errors.New("this run must not connect to the source")
	partitioned := "/{id,identity}"
	// the catalog a user saved: db.a switched to full refresh into its own table, and db.gone
	// selected before it was dropped from the source
	oldA := types.NewStream("a", "db", nil).WithPrimaryKey("id").WithSyncMode(types.FULLREFRESH, types.INCREMENTAL)
	oldA.SyncMode = types.FULLREFRESH
	oldA.DestinationTable = "orders_copy"
	savedCatalog := &types.Catalog{
		Streams: []*types.ConfiguredStream{oldA.Wrap(0), types.NewStream("gone", "db", nil).Wrap(0)},
		SelectedStreams: map[string][]types.StreamMetadata{"db": {
			{StreamName: "a", PartitionRegex: partitioned},
			{StreamName: "gone"},
		}},
	}
	// the same catalog with db.a's partitioning changed
	newA := types.NewStream("a", "db", nil).WithPrimaryKey("id").WithSyncMode(types.FULLREFRESH)
	newA.SyncMode = types.FULLREFRESH
	repartitioned := &types.Catalog{
		Streams:         []*types.ConfiguredStream{newA.Wrap(0)},
		SelectedStreams: map[string][]types.StreamMetadata{"db": {{StreamName: "a", PartitionRegex: "/{id,bucket,4}"}}},
	}
	unpartitioned := &types.Catalog{
		Streams:         []*types.ConfiguredStream{newA.Wrap(0)},
		SelectedStreams: map[string][]types.StreamMetadata{"db": {{StreamName: "a"}}},
	}
	const legacyStreams = `{"selected_streams":{"db":[{"stream_name":"a","partition_regex":"/{id,identity}","normalization":true}]},
		"streams":[{"stream":{"name":"a","namespace":"db","sync_mode":"incremental","cursor_field":"id",
		"supported_sync_modes":["full_refresh","incremental"],"source_defined_primary_key":["id"],
		"type_schema":{"properties":{"id":{"type":["integer"]}}}}}]}`

	testCases := []struct {
		name string
		args []string
		// catalog and newCatalog are written as {,new_}available_streams.json and {,new_}selected_streams.json
		catalog       *types.Catalog
		newCatalog    *types.Catalog
		legacyCatalog string
		noStreams     bool
		setupErr      error
		wantErr       string
		wantErrCode   string
		// outputPrefix names the catalog files the run writes: "" or "difference_"
		outputPrefix string
		// wantSelected maps each selected stream to its sync mode and partition regex
		wantSelected map[string]string
		wantStreams  []string
	}{
		{
			name: "a first discover writes every source stream, each selected with its default sync mode",
			args: []string{"--config", "config.json"},
			wantSelected: map[string]string{
				"db.a": "incremental cursor=id partition=",
				"db.b": "full_refresh cursor= partition=",
			},
			wantStreams: []string{"db.a", "db.b"},
		},
		{
			name:    "a discover over a saved catalog keeps the user's choices and drops streams the source lost",
			args:    []string{"--config", "config.json", "--available-streams", "available_streams.json", "--selected-streams", "selected_streams.json"},
			catalog: savedCatalog,
			wantSelected: map[string]string{
				"db.a": "full_refresh cursor= partition=" + partitioned,
			},
			wantStreams: []string{"db.a", "db.b"},
		},
		{
			name:        "a source with no streams fails discover",
			args:        []string{"--config", "config.json"},
			noStreams:   true,
			wantErr:     "no streams found in connector",
			wantErrCode: "catalog.no_streams_discovered",
		},
		{
			name:     "a source that cannot connect fails discover",
			args:     []string{"--config", "config.json"},
			setupErr: refused,
			wantErr:  refused.Error(),
		},
		{
			name:        "a missing config file fails discover",
			args:        []string{"--config", "missing.json"},
			wantErr:     "missing.json",
			wantErrCode: "config.file_unreadable",
		},
		{
			name:        "an unknown target query engine fails before connecting",
			args:        []string{"--config", "config.json", "--target-query-engines", "notanengine"},
			setupErr:    notToConnect,
			wantErr:     "notanengine",
			wantErrCode: "catalog.query_engine_invalid",
		},
		{
			name:        "converting needs the legacy streams file",
			args:        []string{"--convert-streams"},
			wantErr:     "--convert-streams requires --streams",
			wantErrCode: "config.flag_missing",
		},
		{
			name:          "converting splits a legacy streams file without connecting",
			args:          []string{"--convert-streams", "--streams", "streams.json"},
			legacyCatalog: legacyStreams,
			setupErr:      notToConnect,
			wantSelected: map[string]string{
				"db.a": "incremental cursor=id partition=" + partitioned,
			},
			wantStreams: []string{"db.a"},
		},
		{
			name: "a difference run writes only the streams whose settings changed",
			args: []string{
				"--available-streams", "available_streams.json", "--selected-streams", "selected_streams.json",
				"--difference-available-streams", "new_available_streams.json", "--difference-selected-streams", "new_selected_streams.json",
			},
			catalog:      unpartitioned,
			newCatalog:   repartitioned,
			setupErr:     notToConnect,
			outputPrefix: "difference_",
			wantSelected: map[string]string{
				"db.a": "full_refresh cursor= partition=/{id,bucket,4}",
			},
			wantStreams: []string{"db.a"},
		},
		{
			name: "a difference run whose old catalog does not exist fails",
			args: []string{
				"--available-streams", "available_streams.json", "--selected-streams", "selected_streams.json",
				"--difference-available-streams", "new_available_streams.json", "--difference-selected-streams", "new_selected_streams.json",
			},
			newCatalog: repartitioned,
			setupErr:   notToConnect,
			wantErr:    "failed to read old catalog",
		},
		{
			name: "a difference run whose new catalog does not exist fails",
			args: []string{
				"--available-streams", "available_streams.json", "--selected-streams", "selected_streams.json",
				"--difference-available-streams", "new_available_streams.json", "--difference-selected-streams", "new_selected_streams.json",
			},
			catalog:  unpartitioned,
			setupErr: notToConnect,
			wantErr:  "failed to read new catalog",
		},
		{
			name:        "an available streams file without its selected streams file fails before connecting",
			args:        []string{"--config", "config.json", "--available-streams", "available_streams.json"},
			setupErr:    notToConnect,
			wantErr:     "--available-streams and --selected-streams must be passed",
			wantErrCode: "config.incomplete_catalog_flag_pair",
		},
		{
			name:        "a difference available streams file without its selected streams file fails before connecting",
			args:        []string{"--config", "config.json", "--difference-available-streams", "new_available_streams.json"},
			setupErr:    notToConnect,
			wantErr:     "--difference-available-streams and --difference-selected-streams must be passed together",
			wantErrCode: "config.incomplete_difference_flag_pair",
		},
		{
			name:        "a destination config that does not exist fails before connecting",
			args:        []string{"--config", "config.json", "--destination", "missing_destination.json"},
			setupErr:    notToConnect,
			wantErr:     "missing_destination.json",
			wantErrCode: "config.file_unreadable",
		},
		{
			name:        "an empty --config fails before connecting",
			args:        []string{"--config", ""},
			setupErr:    notToConnect,
			wantErr:     "--config not passed",
			wantErrCode: "config.flag_missing",
		},
		{
			name:        "a saved catalog that does not exist fails before connecting",
			args:        []string{"--config", "config.json", "--available-streams", "available_streams.json", "--selected-streams", "selected_streams.json"},
			setupErr:    notToConnect,
			wantErr:     "available_streams.json",
			wantErrCode: "config.file_unreadable",
		},
		{
			name:        "converting a streams file that does not exist fails",
			args:        []string{"--convert-streams", "--streams", "streams.json"},
			setupErr:    notToConnect,
			wantErr:     "streams.json",
			wantErrCode: "config.file_unreadable",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configDir := t.TempDir()
			writeTestFile(t, configDir, "config.json", map[string]any{"host": "db.internal"})
			if tc.catalog != nil {
				require.NoError(t, tc.catalog.WriteSplitToFiles(filepath.Join(configDir, "available_streams.json"), filepath.Join(configDir, "selected_streams.json")))
			}
			if tc.newCatalog != nil {
				require.NoError(t, tc.newCatalog.WriteSplitToFiles(filepath.Join(configDir, "new_available_streams.json"), filepath.Join(configDir, "new_selected_streams.json")))
			}
			if tc.legacyCatalog != "" {
				writeTestFile(t, configDir, "streams.json", tc.legacyCatalog)
			}
			args := append([]string{"discover"}, tc.args...)
			for i, arg := range args {
				if strings.HasSuffix(arg, ".json") {
					args[i] = filepath.Join(configDir, arg)
				}
			}
			source := &commandTestSource{setupErr: tc.setupErr, streams: commandTestStreams()}
			if tc.noStreams {
				source.streams = nil
			}

			err := runCLI(t, source, configDir, args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				if tc.wantErrCode != "" {
					assert.Equal(t, tc.wantErrCode, errs.From(err).Code)
				}
				return
			}
			require.NoError(t, err)
			written, err := types.ResolveCatalog("", filepath.Join(configDir, tc.outputPrefix+"available_streams.json"), filepath.Join(configDir, tc.outputPrefix+"selected_streams.json"))
			require.NoError(t, err)
			var streamIDs []string
			byID := map[string]*types.ConfiguredStream{}
			for _, stream := range written.Streams {
				streamIDs = append(streamIDs, stream.ID())
				byID[stream.ID()] = stream
			}
			assert.Equal(t, tc.wantStreams, streamIDs)
			selected := map[string]string{}
			for namespace, metadata := range written.SelectedStreams {
				for _, md := range metadata {
					stream, found := byID[namespace+"."+md.StreamName]
					require.True(t, found, "selected stream %s.%s is in streams[]", namespace, md.StreamName)
					stream.StreamMetadata = md
					primaryCursor, _ := stream.Cursor()
					if stream.GetSyncMode() != types.INCREMENTAL {
						primaryCursor = ""
					}
					selected[stream.ID()] = string(stream.GetSyncMode()) + " cursor=" + primaryCursor + " partition=" + md.PartitionRegex
				}
			}
			assert.Equal(t, tc.wantSelected, selected)
		})
	}
}
