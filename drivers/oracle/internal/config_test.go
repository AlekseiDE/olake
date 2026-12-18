package driver

import (
	"testing"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigValidate(t *testing.T) {
	testCases := []struct {
		name string
		// edit changes a config every check accepts
		edit       func(c *Config)
		wantErr    string
		wantCode   string
		wantConfig *Config
	}{
		{
			name: "an empty host is refused",
			edit: func(c *Config) {
				c.Host = ""
			},
			wantErr:  "empty host name",
			wantCode: "oracle.host_missing",
		},
		{
			name: "a host with a URL scheme is refused",
			edit: func(c *Config) {
				c.Host = "https://db.internal"
			},
			wantErr:  "host should not contain http or https",
			wantCode: "oracle.host_scheme_included",
		},
		{
			name: "a port of 0 is refused",
			edit: func(c *Config) {
				c.Port = 0
			},
			wantErr:  "invalid port number",
			wantCode: "oracle.port_invalid",
		},
		{
			name: "a port past 65535 is refused",
			edit: func(c *Config) {
				c.Port = 65536
			},
			wantErr:  "invalid port number",
			wantCode: "oracle.port_invalid",
		},
		{
			name: "a missing username is refused",
			edit: func(c *Config) {
				c.Username = ""
			},
			wantErr:  "username is required",
			wantCode: "oracle.username_missing",
		},
		{
			name: "neither a service name nor a SID is refused",
			edit: func(c *Config) {
				c.ServiceName = ""
			},
			wantErr:  "service_name or sid is required",
			wantCode: "oracle.service_name_or_sid_missing",
		},
		{
			name: "negative max threads are refused",
			edit: func(c *Config) {
				c.MaxThreads = -1
			},
			wantErr:  "max threads is invalid",
			wantCode: "config.max_threads_invalid",
		},
		{
			name: "a negative retry count is refused",
			edit: func(c *Config) {
				c.RetryCount = -1
			},
			wantErr:  "retry count is invalid",
			wantCode: "config.retry_count_invalid",
		},
		{
			name: "an SSL block without a mode is refused",
			edit: func(c *Config) {
				c.SSLConfiguration = &utils.SSLConfig{}
			},
			wantErr:  "failed to validate ssl config",
			wantCode: "config.ssl_mode_missing",
		},
		{
			name: "unset limits take their defaults and SSL is off",
			edit: func(*Config) {},
			wantConfig: &Config{
				Host:             "db.internal",
				Username:         "olake",
				ServiceName:      "ORCLPDB1",
				Port:             1521,
				MaxThreads:       constants.DefaultThreadCount,
				RetryCount:       constants.DefaultRetryCount,
				SSLConfiguration: &utils.SSLConfig{Mode: utils.SSLModeDisable},
			},
		},
		{
			name: "a SID stands in for the service name, and set limits and SSL are kept",
			edit: func(c *Config) {
				c.ServiceName = ""
				c.SID = "ORCL"
				c.MaxThreads = 8
				c.RetryCount = 1
				c.SSLConfiguration = &utils.SSLConfig{Mode: utils.SSLModeRequire}
			},
			wantConfig: &Config{
				Host:             "db.internal",
				Username:         "olake",
				SID:              "ORCL",
				Port:             1521,
				MaxThreads:       8,
				RetryCount:       1,
				SSLConfiguration: &utils.SSLConfig{Mode: utils.SSLModeRequire},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			config := &Config{
				Host:        "db.internal",
				Username:    "olake",
				ServiceName: "ORCLPDB1",
				Port:        1521,
			}
			tc.edit(config)

			err := config.Validate()

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, tc.wantCode, errs.From(err).Code)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantConfig, config)
		})
	}
}
