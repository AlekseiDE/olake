package telemetry

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/constants"
)

// ipLookupTransport stands in for ipify and ipinfo, which Init asks through http.DefaultTransport,
// so Init runs without leaving the process. Any other request fails.
type ipLookupTransport struct {
	ip       string
	location string

	mu   sync.Mutex
	urls []string
}

func (l *ipLookupTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	l.mu.Lock()
	l.urls = append(l.urls, r.URL.String())
	l.mu.Unlock()
	var body string
	switch r.URL.Host {
	case "api.ipify.org":
		body = l.ip
	case "ipinfo.io":
		body = l.location
	default:
		return nil, errors.New("the test allows no request to " + r.URL.Host)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(body)),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

func (l *ipLookupTransport) requested() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.urls...)
}

// TestInit sits in a file that sorts before telemetry_test.go: Init closes initDone, which the
// other tests close through markInitDone, so it must run first and only once per process.
func TestInit(t *testing.T) {
	testCases := []struct {
		name         string
		eventProps   string
		ip           string
		location     string
		wantUserID   string
		wantService  string
		wantAIAgent  bool
		wantLocation *LocationInfo
		wantRequests []string
	}{
		{
			name:         "builds the client from telemetry.json, the outbound IP and where it is",
			eventProps:   `{"distinct_id":"ui-user-7","service":"olake-ui","is_ai_agent":true}`,
			ip:           "203.0.113.7",
			location:     `{"country":"IN","region":"Karnataka","city":"Bengaluru"}`,
			wantUserID:   "ui-user-7",
			wantService:  "olake-ui",
			wantAIAgent:  true,
			wantLocation: &LocationInfo{Country: "IN", Region: "Karnataka", City: "Bengaluru"},
			wantRequests: []string{"https://api.ipify.org?format=text", "https://ipinfo.io/203.0.113.7/json"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFolder := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(configFolder, eventPropsFile), []byte(tc.eventProps), 0o600))
			previousFolder := viper.Get(constants.ConfigFolder)
			viper.Set(constants.ConfigFolder, configFolder)
			lookups := &ipLookupTransport{ip: tc.ip, location: tc.location}
			previousTransport, previousClient := http.DefaultTransport, telemetry
			http.DefaultTransport = lookups
			t.Cleanup(func() {
				http.DefaultTransport = previousTransport
				viper.Set(constants.ConfigFolder, previousFolder)
				// Init's client posts to the real endpoint, so no later test may find it
				telemetry = previousClient
			})

			withDisabled(t, false, func() {
				ran := false
				initDoneOnce.Do(func() {
					ran = true
					Init()
					<-initDone
				})
				if !ran {
					t.Skip("an earlier test closed initDone, which Init closes too")
				}
			})

			require.NotNil(t, telemetry)
			assert.Equal(t, tc.wantRequests, lookups.requested())
			assert.Equal(t, tc.ip, telemetry.ipAddress)
			assert.Equal(t, tc.wantLocation, telemetry.locationInfo)
			assert.Equal(t, tc.wantUserID, telemetry.userID)
			assert.Equal(t, tc.wantService, telemetry.service)
			assert.Equal(t, tc.wantAIAgent, telemetry.isAIAgent)
			assert.Equal(t, runtime.GOOS, telemetry.platform.OS)
			assert.Equal(t, runtime.GOARCH, telemetry.platform.Arch)
		})
	}
}
