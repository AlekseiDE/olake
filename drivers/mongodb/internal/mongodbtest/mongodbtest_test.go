package mongodbtest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestMongoServiceReady(t *testing.T) {
	testCases := []struct {
		name string
		// service, when set, is checked in place of the shared replica set.
		service  *testhandler.Service
		canceled bool
		wantErr  string
	}{
		{
			name: "the shared replica set has a writable primary",
		},
		{
			name:     "fails when the server cannot be asked",
			canceled: true,
			wantErr:  context.Canceled.Error(),
		},
		{
			name: "fails on a port no address can have",
			service: &testhandler.Service{
				Port: -1,
			},
			wantErr: "error parsing uri",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			service := Source.Service()
			if tc.service != nil {
				service = tc.service
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.canceled {
				cancel()
			}

			err := Source.Service().Ready(ctx, service)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}
