package types

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/goccy/go-json"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/testutils"
)

// Loads stateJSON as a resumed sync reads its state file. Writes go to a temp state file because
// with no path set, LogState exits the test binary.
func newStateForStateTest(t *testing.T, stateJSON string) (*State, string) {
	t.Helper()
	testutils.UseStateFile(t)
	state := &State{RWMutex: &sync.RWMutex{}, Type: StreamType}
	if stateJSON != "" {
		resumedFrom := filepath.Join(t.TempDir(), "resumed_state.json")
		require.NoError(t, os.WriteFile(resumedFrom, []byte(stateJSON), 0o600))
		require.NoError(t, utils.UnmarshalFile(resumedFrom, state, false))
	}
	return state, viper.GetString(constants.StatePath)
}

// reloadStateFileForStateTest reads back the state file a sync left behind, as the next run resumes from it.
func reloadStateFileForStateTest(t *testing.T, statePath string) *State {
	t.Helper()
	state := &State{RWMutex: &sync.RWMutex{}}
	require.NoError(t, utils.UnmarshalFile(statePath, state, false))
	return state
}

func newStreamForStateTest(namespace, name string, mode SyncMode, cursorField string) *ConfiguredStream {
	return &ConfiguredStream{
		Stream: &Stream{
			Name:        name,
			Namespace:   namespace,
			SyncMode:    mode,
			CursorField: cursorField,
		},
	}
}

func chunkArrayForStateTest(chunks *Set[Chunk]) []Chunk {
	if chunks == nil {
		return nil
	}
	return chunks.Array()
}

func TestStateSetType(t *testing.T) {
	testCases := []struct {
		name      string
		stateType StateType
		want      string
	}{
		{
			name:      "global state is shared by every stream",
			stateType: GlobalType,
			want:      `{"type":"GLOBAL"}`,
		},
		{
			name:      "stream state is kept per stream",
			stateType: StreamType,
			want:      `{"type":"STREAM"}`,
		},
		{
			name:      "mixed state",
			stateType: MixedType,
			want:      `{"type":"MIXED"}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state := &State{RWMutex: &sync.RWMutex{}}
			state.SetType(tc.stateType)

			assert.Equal(t, tc.stateType, state.Type)
			written, err := json.Marshal(state)
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(written))
		})
	}
}

func TestStateSetChunks(t *testing.T) {
	testCases := []struct {
		name        string
		stateJSON   string
		stream      *ConfiguredStream
		chunks      []Chunk
		wantChunks  []Chunk
		wantStreams int
		wantCursor  any
	}{
		{
			name:        "full refresh keeps no chunks in state",
			stream:      newStreamForStateTest("public", "users", FULLREFRESH, ""),
			chunks:      []Chunk{{Min: nil, Max: "m"}},
			wantChunks:  nil,
			wantStreams: 0,
		},
		{
			name:   "cdc stream records its pending chunks",
			stream: newStreamForStateTest("public", "users", CDC, ""),
			chunks: []Chunk{{Min: nil, Max: "m"}, {Min: "m", Max: nil}},
			wantChunks: []Chunk{
				{Min: nil, Max: "m"},
				{Min: "m", Max: nil},
			},
			wantStreams: 1,
		},
		{
			name:        "stream already in state keeps one entry and its cursor",
			stateJSON:   `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}]}`,
			stream:      newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			chunks:      []Chunk{{Min: nil, Max: nil}},
			wantChunks:  []Chunk{{Min: nil, Max: nil}},
			wantStreams: 1,
			wantCursor:  "2024-01-01T00:00:00Z",
		},
		{
			name:        "new chunks replace the ones a stream had",
			stateJSON:   `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":"a","max":"b"}]}}]}`,
			stream:      newStreamForStateTest("public", "users", CDC, ""),
			chunks:      []Chunk{{Min: "x", Max: "y"}},
			wantChunks:  []Chunk{{Min: "x", Max: "y"}},
			wantStreams: 1,
		},
		{
			name:        "same table in another namespace gets its own entry",
			stateJSON:   `{"type":"STREAM","streams":[{"stream":"users","namespace":"archive","sync_mode":"cdc","state":{"chunks":[{"min":"a","max":"b"}]}}]}`,
			stream:      newStreamForStateTest("public", "users", CDC, ""),
			chunks:      []Chunk{{Min: "x", Max: "y"}},
			wantChunks:  []Chunk{{Min: "x", Max: "y"}},
			wantStreams: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, statePath := newStateForStateTest(t, tc.stateJSON)

			state.SetChunks(tc.stream, NewSet(tc.chunks...))

			assert.Len(t, state.Streams, tc.wantStreams)
			if tc.wantChunks == nil {
				assert.Nil(t, state.GetChunks(tc.stream))
				assert.NoFileExists(t, statePath)
				return
			}
			assert.ElementsMatch(t, tc.wantChunks, chunkArrayForStateTest(state.GetChunks(tc.stream)))
			resumed := reloadStateFileForStateTest(t, statePath)
			assert.ElementsMatch(t, tc.wantChunks, chunkArrayForStateTest(resumed.GetChunks(tc.stream)))
			assert.Equal(t, tc.wantCursor, resumed.GetCursor(tc.stream, "updated_at"))
		})
	}
}

func TestStateGetChunks(t *testing.T) {
	testCases := []struct {
		name      string
		stateJSON string
		stream    *ConfiguredStream
		want      []Chunk
	}{
		{
			name:      "pending chunks of the stream",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":"m"},{"min":"m","max":null}]}}]}`,
			stream:    newStreamForStateTest("public", "users", CDC, ""),
			want: []Chunk{
				{Min: nil, Max: "m"},
				{Min: "m", Max: nil},
			},
		},
		{
			name:      "every chunk committed",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[]}}]}`,
			stream:    newStreamForStateTest("public", "users", CDC, ""),
			want:      []Chunk{},
		},
		{
			name:      "stream missing from state",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"orders","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":null}]}}]}`,
			stream:    newStreamForStateTest("public", "users", CDC, ""),
			want:      nil,
		},
		{
			name:      "same table in another namespace",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"archive","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":null}]}}]}`,
			stream:    newStreamForStateTest("public", "users", CDC, ""),
			want:      nil,
		},
		{
			name:      "stream holding only a cursor",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}]}`,
			stream:    newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			want:      nil,
		},
		{
			name:      "chunks that are not a list",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":"pending"}}]}`,
			stream:    newStreamForStateTest("public", "users", CDC, ""),
			want:      nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := newStateForStateTest(t, tc.stateJSON)

			got := state.GetChunks(tc.stream)

			if tc.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.ElementsMatch(t, tc.want, got.Array())
		})
	}
}

func TestStateRemoveChunk(t *testing.T) {
	testCases := []struct {
		name          string
		stateJSON     string
		stream        *ConfiguredStream
		committed     Chunk
		wantRemaining int
		wantChunks    []Chunk
	}{
		{
			name:          "committed chunk leaves the pending ones",
			stateJSON:     `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":"g"},{"min":"g","max":"p"},{"min":"p","max":null}]}}]}`,
			stream:        newStreamForStateTest("public", "users", CDC, ""),
			committed:     Chunk{Min: "g", Max: "p"},
			wantRemaining: 2,
			wantChunks: []Chunk{
				{Min: nil, Max: "g"},
				{Min: "p", Max: nil},
			},
		},
		{
			name:          "last committed chunk completes the backfill",
			stateJSON:     `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":null}]}}]}`,
			stream:        newStreamForStateTest("public", "users", CDC, ""),
			committed:     Chunk{Min: nil, Max: nil},
			wantRemaining: 0,
			wantChunks:    []Chunk{},
		},
		{
			name:          "chunk that is not pending changes nothing",
			stateJSON:     `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":"g"},{"min":"g","max":null}]}}]}`,
			stream:        newStreamForStateTest("public", "users", CDC, ""),
			committed:     Chunk{Min: "x", Max: "y"},
			wantRemaining: 2,
			wantChunks: []Chunk{
				{Min: nil, Max: "g"},
				{Min: "g", Max: nil},
			},
		},
		{
			name:          "stream missing from state",
			stateJSON:     `{"type":"STREAM","streams":[{"stream":"orders","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":null}]}}]}`,
			stream:        newStreamForStateTest("public", "users", CDC, ""),
			committed:     Chunk{Min: nil, Max: nil},
			wantRemaining: -1,
			wantChunks:    nil,
		},
		{
			name:          "stream without chunks",
			stateJSON:     `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}]}`,
			stream:        newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			committed:     Chunk{Min: nil, Max: nil},
			wantRemaining: -1,
			wantChunks:    nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, statePath := newStateForStateTest(t, tc.stateJSON)

			remaining := state.RemoveChunk(tc.stream, tc.committed)

			assert.Equal(t, tc.wantRemaining, remaining)
			resumed := reloadStateFileForStateTest(t, statePath)
			for _, current := range []*State{state, resumed} {
				if tc.wantChunks == nil {
					assert.Nil(t, current.GetChunks(tc.stream))
					continue
				}
				assert.ElementsMatch(t, tc.wantChunks, chunkArrayForStateTest(current.GetChunks(tc.stream)))
			}
		})
	}
}

func TestStateResetCursor(t *testing.T) {
	testCases := []struct {
		name       string
		stateJSON  string
		stream     *ConfiguredStream
		other      *ConfiguredStream
		wantCursor map[string]any
		wantChunks []Chunk
		wantOther  map[string]any
	}{
		{
			name:      "primary and secondary cursors are dropped",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z","id":"42","chunks":[{"min":null,"max":null}]}}]}`,
			stream:    newStreamForStateTest("public", "users", INCREMENTAL, "updated_at:id"),
			wantCursor: map[string]any{
				"updated_at": nil,
				"id":         nil,
			},
			wantChunks: []Chunk{{Min: nil, Max: nil}},
		},
		{
			name:      "values that are not the stream's cursor stay",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z","id":"42"}}]}`,
			stream:    newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			wantCursor: map[string]any{
				"updated_at": nil,
				"id":         "42",
			},
		},
		{
			name:      "other streams keep their cursor",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"archive","sync_mode":"incremental","state":{"updated_at":"2023-01-01T00:00:00Z"}},{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}]}`,
			stream:    newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			other:     newStreamForStateTest("archive", "users", INCREMENTAL, "updated_at"),
			wantCursor: map[string]any{
				"updated_at": nil,
			},
			wantOther: map[string]any{
				"updated_at": "2023-01-01T00:00:00Z",
			},
		},
		{
			name:      "stream missing from state",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"archive","sync_mode":"incremental","state":{"updated_at":"2023-01-01T00:00:00Z"}}]}`,
			stream:    newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			other:     newStreamForStateTest("archive", "users", INCREMENTAL, "updated_at"),
			wantCursor: map[string]any{
				"updated_at": nil,
			},
			wantOther: map[string]any{
				"updated_at": "2023-01-01T00:00:00Z",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, statePath := newStateForStateTest(t, tc.stateJSON)

			state.ResetCursor(tc.stream)

			resumed := reloadStateFileForStateTest(t, statePath)
			for _, current := range []*State{state, resumed} {
				for key, want := range tc.wantCursor {
					assert.Equal(t, want, current.GetCursor(tc.stream, key), "cursor %s", key)
				}
				assert.ElementsMatch(t, tc.wantChunks, chunkArrayForStateTest(current.GetChunks(tc.stream)))
				for key, want := range tc.wantOther {
					assert.Equal(t, want, current.GetCursor(tc.other, key), "other stream cursor %s", key)
				}
			}
		})
	}
}

func TestStateHasCompletedBackfill(t *testing.T) {
	testCases := []struct {
		name      string
		stateJSON string
		want      bool
	}{
		{
			name:      "global state lists the stream",
			stateJSON: `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"},"streams":["public.users"]}}`,
			want:      true,
		},
		{
			name:      "global state lists only other streams",
			stateJSON: `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"},"streams":["public.orders"]}}`,
			want:      false,
		},
		{
			name:      "global state without streams",
			stateJSON: `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"}}}`,
			want:      false,
		},
		{
			name:      "global state not started",
			stateJSON: `{"type":"GLOBAL"}`,
			want:      false,
		},
		{
			name:      "stream state with every chunk committed",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[]}}]}`,
			want:      true,
		},
		{
			name:      "stream state with a pending chunk",
			stateJSON: `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":null}]}}]}`,
			want:      false,
		},
		{
			name:      "stream state before chunking",
			stateJSON: `{"type":"STREAM"}`,
			want:      false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := newStateForStateTest(t, tc.stateJSON)

			got := state.HasCompletedBackfill(newStreamForStateTest("public", "users", CDC, ""))

			assert.Equal(t, tc.want, got)
		})
	}
}

func TestStateSetGlobal(t *testing.T) {
	testCases := []struct {
		name        string
		stateJSON   string
		globalState any
		streams     []string
		wantState   any
		wantStreams []string
	}{
		{
			name:        "first position records its streams",
			stateJSON:   `{"type":"GLOBAL"}`,
			globalState: map[string]any{"lsn": "0/16B3748"},
			streams:     []string{"public.users"},
			wantState:   map[string]any{"lsn": "0/16B3748"},
			wantStreams: []string{"public.users"},
		},
		{
			name:        "new position replaces the stored one and keeps its streams",
			stateJSON:   `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"},"streams":["public.users"]}}`,
			globalState: map[string]any{"lsn": "0/2000000"},
			wantState:   map[string]any{"lsn": "0/2000000"},
			wantStreams: []string{"public.users"},
		},
		{
			name:        "nil position keeps the stored one and adds the streams",
			stateJSON:   `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"},"streams":["public.users"]}}`,
			globalState: nil,
			streams:     []string{"public.orders", "public.users"},
			wantState:   map[string]any{"lsn": "0/16B3748"},
			wantStreams: []string{"public.users", "public.orders"},
		},
		{
			name:        "streams join a position that had none",
			stateJSON:   `{"type":"GLOBAL","global":{"state":{"lsn":"0/16B3748"}}}`,
			globalState: nil,
			streams:     []string{"public.orders"},
			wantState:   map[string]any{"lsn": "0/16B3748"},
			wantStreams: []string{"public.orders"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, statePath := newStateForStateTest(t, tc.stateJSON)

			state.SetGlobal(tc.globalState, tc.streams...)

			resumed := reloadStateFileForStateTest(t, statePath)
			for _, current := range []*State{state, resumed} {
				global := current.GetGlobal()
				require.NotNil(t, global)
				assert.Equal(t, tc.wantState, global.State)
				require.NotNil(t, global.Streams)
				assert.ElementsMatch(t, tc.wantStreams, global.Streams.Array())
			}
		})
	}
}

func TestStateSetCursor(t *testing.T) {
	testCases := []struct {
		name        string
		stateJSON   string
		stream      *ConfiguredStream
		key         string
		value       any
		wantStreams int
		wantCursor  any
		otherStream *ConfiguredStream
		wantOther   any
	}{
		{
			name:        "empty cursor field is not stored",
			stream:      newStreamForStateTest("public", "users", INCREMENTAL, ""),
			key:         "",
			value:       "2024-01-01T00:00:00Z",
			wantStreams: 0,
			wantCursor:  nil,
		},
		{
			name:        "first cursor adds the stream to state",
			stream:      newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			key:         "updated_at",
			value:       "2024-01-01T00:00:00Z",
			wantStreams: 1,
			wantCursor:  "2024-01-01T00:00:00Z",
		},
		{
			name:        "cursor of a stream in state is updated in place",
			stateJSON:   `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}]}`,
			stream:      newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			key:         "updated_at",
			value:       "2024-02-01T00:00:00Z",
			wantStreams: 1,
			wantCursor:  "2024-02-01T00:00:00Z",
		},
		{
			name:        "same table in another namespace keeps its cursor",
			stateJSON:   `{"type":"STREAM","streams":[{"stream":"users","namespace":"archive","sync_mode":"incremental","state":{"updated_at":"2023-01-01T00:00:00Z"}}]}`,
			stream:      newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			key:         "updated_at",
			value:       "2024-02-01T00:00:00Z",
			wantStreams: 2,
			wantCursor:  "2024-02-01T00:00:00Z",
			otherStream: newStreamForStateTest("archive", "users", INCREMENTAL, "updated_at"),
			wantOther:   "2023-01-01T00:00:00Z",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, statePath := newStateForStateTest(t, tc.stateJSON)

			state.SetCursor(tc.stream, tc.key, tc.value)

			assert.Len(t, state.Streams, tc.wantStreams)
			if tc.wantStreams == 0 {
				assert.NoFileExists(t, statePath)
				return
			}
			resumed := reloadStateFileForStateTest(t, statePath)
			assert.Len(t, resumed.Streams, tc.wantStreams)
			for _, current := range []*State{state, resumed} {
				assert.Equal(t, tc.wantCursor, current.GetCursor(tc.stream, tc.key))
				if tc.otherStream != nil {
					assert.Equal(t, tc.wantOther, current.GetCursor(tc.otherStream, tc.key))
				}
			}
		})
	}
}

func TestStateGetCursor(t *testing.T) {
	stateJSON := `{"type":"STREAM","streams":[{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z","id":42}}]}`
	testCases := []struct {
		name   string
		stream *ConfiguredStream
		key    string
		want   any
	}{
		{
			name:   "stored primary cursor",
			stream: newStreamForStateTest("public", "users", INCREMENTAL, "updated_at:id"),
			key:    "updated_at",
			want:   "2024-01-01T00:00:00Z",
		},
		{
			name:   "stored secondary cursor",
			stream: newStreamForStateTest("public", "users", INCREMENTAL, "updated_at:id"),
			key:    "id",
			want:   float64(42),
		},
		{
			name:   "empty cursor field",
			stream: newStreamForStateTest("public", "users", INCREMENTAL, "updated_at"),
			key:    "",
			want:   nil,
		},
		{
			name:   "cursor never stored",
			stream: newStreamForStateTest("public", "users", INCREMENTAL, "created_at"),
			key:    "created_at",
			want:   nil,
		},
		{
			name:   "stream missing from state",
			stream: newStreamForStateTest("public", "orders", INCREMENTAL, "updated_at"),
			key:    "updated_at",
			want:   nil,
		},
		{
			name:   "same table in another namespace",
			stream: newStreamForStateTest("archive", "users", INCREMENTAL, "updated_at"),
			key:    "updated_at",
			want:   nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			state, _ := newStateForStateTest(t, stateJSON)

			assert.Equal(t, tc.want, state.GetCursor(tc.stream, tc.key))
		})
	}
}

func TestStreamStateMarshalJSON(t *testing.T) {
	testCases := []struct {
		name    string
		entries map[any]any
		want    string
	}{
		{
			name: "cursor values are written under state",
			entries: map[any]any{
				"updated_at": "2024-01-01T00:00:00Z",
				"id":         int64(42),
			},
			want: `{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z","id":42}}`,
		},
		{
			name: "chunks are written as a list",
			entries: map[any]any{
				ChunksKey: NewSet(Chunk{Min: nil, Max: "m"}),
			},
			want: `{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"chunks":[{"min":null,"max":"m"}]}}`,
		},
		{
			name:    "empty state is an empty object",
			entries: map[any]any{},
			want:    `{"stream":"users","namespace":"public","sync_mode":"incremental","state":{}}`,
		},
		{
			name: "key that is not a string is left out",
			entries: map[any]any{
				7: "lost",
			},
			want: `{"stream":"users","namespace":"public","sync_mode":"incremental","state":{}}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			streamState := &StreamState{
				Stream:    "users",
				Namespace: "public",
				SyncMode:  "incremental",
			}
			for key, value := range tc.entries {
				streamState.State.Store(key, value)
			}

			got, err := streamState.MarshalJSON()

			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(got))
		})
	}
}

func TestStreamStateUnmarshalJSON(t *testing.T) {
	testCases := []struct {
		name           string
		input          string
		wantErr        bool
		wantStream     string
		wantNamespace  string
		wantSyncMode   string
		wantValues     map[string]any
		wantChunks     []Chunk
		wantHoldsValue bool
	}{
		{
			name:          "cursor values are loaded",
			input:         `{"stream":"users","namespace":"public","sync_mode":"incremental","state":{"updated_at":"2024-01-01T00:00:00Z"}}`,
			wantStream:    "users",
			wantNamespace: "public",
			wantSyncMode:  "incremental",
			wantValues: map[string]any{
				"updated_at": "2024-01-01T00:00:00Z",
			},
			wantHoldsValue: true,
		},
		{
			name:          "chunks become a chunk set",
			input:         `{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[{"min":null,"max":"m"},{"min":"m","max":null}]}}`,
			wantStream:    "users",
			wantNamespace: "public",
			wantSyncMode:  "cdc",
			wantChunks: []Chunk{
				{Min: nil, Max: "m"},
				{Min: "m", Max: nil},
			},
			wantHoldsValue: true,
		},
		{
			name:          "chunks that are not a list are kept as read",
			input:         `{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":"pending"}}`,
			wantStream:    "users",
			wantNamespace: "public",
			wantSyncMode:  "cdc",
			wantValues: map[string]any{
				ChunksKey: "pending",
			},
			wantHoldsValue: true,
		},
		{
			name:           "empty state holds no value",
			input:          `{"stream":"users","namespace":"public","sync_mode":"cdc","state":{}}`,
			wantStream:     "users",
			wantNamespace:  "public",
			wantSyncMode:   "cdc",
			wantHoldsValue: false,
		},
		{
			name:    "chunk that is not an object",
			input:   `{"stream":"users","namespace":"public","sync_mode":"cdc","state":{"chunks":[1]}}`,
			wantErr: true,
		},
		{
			name:    "malformed state",
			input:   `{"stream":"users","state":[]}`,
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			streamState := &StreamState{}

			err := streamState.UnmarshalJSON([]byte(tc.input))

			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantStream, streamState.Stream)
			assert.Equal(t, tc.wantNamespace, streamState.Namespace)
			assert.Equal(t, tc.wantSyncMode, streamState.SyncMode)
			assert.Equal(t, tc.wantHoldsValue, streamState.HoldsValue.Load())
			for key, want := range tc.wantValues {
				got, _ := streamState.State.Load(key)
				assert.Equal(t, want, got, "state key %s", key)
			}
			rawChunks, _ := streamState.State.Load(ChunksKey)
			chunks, isChunkSet := rawChunks.(*Set[Chunk])
			if tc.wantChunks == nil {
				assert.False(t, isChunkSet)
				return
			}
			require.True(t, isChunkSet)
			assert.ElementsMatch(t, tc.wantChunks, chunks.Array())
		})
	}
}
