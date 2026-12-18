package protocol

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckCmd(t *testing.T) {
	refused := errors.New("dial tcp 10.0.0.1:5432: connection refused")
	reachableDestination := map[string]any{"type": commandTestDestination, "writer": map[string]any{}}

	testCases := []struct {
		name string
		// config and destination are the files passed as --config and --destination; nil passes no flag
		config      any
		destination any
		setupErr    error
		checkErr    error
		wantErr     string
		wantStatus  string
		wantMessage string
	}{
		{
			name:        "a reachable destination checks out",
			destination: reachableDestination,
			wantStatus:  "SUCCEEDED",
		},
		{
			name:        "an unreachable destination fails the check with its reason, not the command",
			destination: reachableDestination,
			checkErr:    refused,
			wantStatus:  "FAILED",
			wantMessage: "failed to test destination: " + refused.Error(),
		},
		{
			name:        "a destination type OLake does not know fails the check",
			destination: map[string]any{"type": "blackhole"},
			wantStatus:  "FAILED",
			wantMessage: "invalid destination type has been passed [blackhole]",
		},
		{
			name:       "a source that connects checks out",
			config:     map[string]any{"host": "db.internal"},
			wantStatus: "SUCCEEDED",
		},
		{
			name:        "a source that cannot connect fails the check with its reason",
			config:      map[string]any{"host": "db.internal"},
			setupErr:    refused,
			wantStatus:  "FAILED",
			wantMessage: refused.Error(),
		},
		{
			name:    "a source config that is not JSON fails the command",
			config:  "{host",
			wantErr: "failed to unmarshal file",
		},
		{
			name:    "no config at all fails the command",
			wantErr: "no connector config or destination config provided",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configDir := t.TempDir()
			registerCommandTestDestination(t, &commandTestTables{checkErr: tc.checkErr})
			args := []string{"check"}
			if tc.config != nil {
				args = append(args, "--config", writeTestFile(t, configDir, "config.json", tc.config))
			}
			if tc.destination != nil {
				args = append(args, "--destination", writeTestFile(t, configDir, "destination.json", tc.destination))
			}

			_, logOffset := testLogFile(t)
			err := runCLI(t, &commandTestSource{setupErr: tc.setupErr}, configDir, args...)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			messages := loggedMessages(t, logOffset)
			require.Len(t, messages, 1)
			assert.Equal(t, "CONNECTION_STATUS", messages[0]["type"])
			status, isObject := messages[0]["connectionStatus"].(map[string]any)
			require.True(t, isObject, "connectionStatus is an object")
			assert.Equal(t, tc.wantStatus, status["status"])
			if tc.wantMessage == "" {
				assert.NotContains(t, status, "message")
			} else {
				assert.Equal(t, tc.wantMessage, status["message"])
			}
		})
	}
}
