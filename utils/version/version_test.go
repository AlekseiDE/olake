package version

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestGetOlakeCLIVersion(t *testing.T) {
	testCases := []struct {
		name          string
		driverVersion string
		want          string
	}{
		{
			name:          "the version the driver image was built with",
			driverVersion: "v0.3.4",
			want:          "v0.3.4",
		},
		{
			name:          "an image built without a version",
			driverVersion: "",
			want:          "Not Available",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DRIVER_VERSION", tc.driverVersion)

			assert.Equal(t, tc.want, GetOlakeCLIVersion())
		})
	}
}
