package driver

import (
	"cmp"
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// request fails on the broker with the error classified; without one, a canceled context is.
		request func(ctx context.Context, admin *kadm.Client, topic string) error
		want    errs.Failure
	}{
		{
			name: "a protocol error code in the table takes its category",
			request: func(ctx context.Context, admin *kadm.Client, topic string) error {
				missing := topic + "_missing"
				deleted, err := admin.DeleteTopics(ctx, missing)
				return cmp.Or(err, deleted[missing].Err)
			},
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "3",
				Component:    "kafka",
			},
		},
		{
			name: "a protocol error code outside the table stays unclassified with its code",
			request: func(ctx context.Context, admin *kadm.Client, topic string) error {
				created, err := admin.CreateTopic(ctx, 1, 1, nil, topic)
				return cmp.Or(err, created.Err)
			},
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "36",
				Component:    "kafka",
			},
		},
		{
			name: "an error that is not Kafka's is left to the shared rules",
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := context.Canceled
			if tc.request != nil {
				k := &Kafka{config: testConfig(testhandler.New(t))}
				require.NoError(t, k.Setup(t.Context()))
				t.Cleanup(func() { _ = k.Close() })
				cause = tc.request(t.Context(), k.adminClient, k.config.ConsumerGroupID)
				require.Error(t, cause)
			}

			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}
