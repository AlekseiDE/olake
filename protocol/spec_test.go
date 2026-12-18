package protocol

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/spec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSpecCmd(t *testing.T) {
	const jsonSchema = `{"type":"object","properties":{"host":{"type":"string"}}}`
	var parsedSchema map[string]any
	require.NoError(t, json.Unmarshal([]byte(jsonSchema), &parsedSchema))
	postgresUISchema, err := spec.LoadUISchema("postgres")
	require.NoError(t, err)
	parquetUISchema, err := spec.LoadUISchema("parquet")
	require.NoError(t, err)
	engines, err := json.Marshal(types.QueryEngineCatalog())
	require.NoError(t, err)
	var parsedEngines any
	require.NoError(t, json.Unmarshal(engines, &parsedEngines))

	testCases := []struct {
		name string
		args []string
		// specFile is where the json schema sits, relative to the OLake root
		specFile   string
		wantErr    string
		wantOutput map[string]any
	}{
		{
			name:     "the connector spec pairs its json schema with the connector's ui schema",
			args:     []string{"spec"},
			specFile: "drivers/postgres/resources/spec.json",
			wantOutput: map[string]any{
				"jsonschema": parsedSchema,
				"uischema":   postgresUISchema,
			},
		},
		{
			name:     "a destination spec pairs its json schema with the destination's ui schema",
			args:     []string{"spec", "--destination-type", "parquet"},
			specFile: "destination/parquet/resources/spec.json",
			wantOutput: map[string]any{
				"jsonschema": parsedSchema,
				"uischema":   parquetUISchema,
			},
		},
		{
			name: "the query engines are listed without reading a spec file",
			args: []string{"spec", "--available-query-engines"},
			wantOutput: map[string]any{
				"query_engines": parsedEngines,
			},
		},
		{
			name:    "a missing spec file fails",
			args:    []string{"spec"},
			wantErr: "failed to read spec file",
		},
		{
			name:     "a destination with no ui schema fails",
			args:     []string{"spec", "--destination-type", "blackhole"},
			specFile: "destination/blackhole/resources/spec.json",
			wantErr:  "failed to get ui schema: schema not found",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			olakeRoot := t.TempDir()
			if tc.specFile != "" {
				writeTestFile(t, olakeRoot, tc.specFile, jsonSchema)
			}
			// spec runs from drivers/<driver> and reads spec files relative to the OLake root
			driverDir := filepath.Join(olakeRoot, "drivers", "postgres")
			require.NoError(t, os.MkdirAll(driverDir, 0o750))
			t.Chdir(driverDir)
			configDir := t.TempDir()

			_, logOffset := testLogFile(t)
			err := runCLI(t, &commandTestSource{}, configDir, tc.args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Empty(t, loggedMessages(t, logOffset))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []map[string]any{tc.wantOutput}, loggedMessages(t, logOffset))
		})
	}
}
