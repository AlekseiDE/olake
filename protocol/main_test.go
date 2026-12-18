package protocol

import (
	"os"
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/spf13/viper"
)

// testLogDir holds the olake.log every command run in this package writes to.
var testLogDir string

// TestMain turns telemetry off and starts the logger once per process: telemetry reads its switch
// once, and a command's goroutines still log after it returns, so a second logger start would race.
func TestMain(m *testing.M) {
	if err := os.Setenv("TELEMETRY_DISABLED", "true"); err != nil {
		panic(err)
	}
	var err error
	if testLogDir, err = os.MkdirTemp("", "olake-protocol-test"); err != nil {
		panic(err)
	}
	viper.Set(constants.ConfigFolder, testLogDir)
	logger.Init(false)
	code := m.Run()
	_ = os.RemoveAll(testLogDir)
	os.Exit(code)
}
