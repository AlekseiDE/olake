package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/utils/errs"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// statement fails on the server with the error classified; without one, err is.
		statement string
		err       error
		want      errs.Failure
	}{
		{
			name:      "a mapped Oracle error number names its category",
			statement: "SELECT * FROM MISSING",
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "942",
				Component:    "oracle",
			},
		},
		{
			name:      "an unmapped Oracle error number keeps its code, unclassified",
			statement: "BEGIN RAISE_APPLICATION_ERROR(-20001, 'olake test failure'); END;",
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "20001",
				Component:    "oracle",
			},
		},
		{
			name: "a connection a deadline broke is a timeout",
			err:  fmt.Errorf("failed to retrieve chunks: %w", network.ErrConnReset),
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "connection_break_on_timeout",
				Component:    "oracle",
			},
		},
		{
			name: "an error that is not Oracle's is left to the shared rules",
			err:  fmt.Errorf("failed to ping database: %w", context.DeadlineExceeded),
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.err
			if tc.statement != "" {
				driver, _ := testOracleTable(t, nil, "ORDERS")
				_, cause := driver.client.ExecContext(t.Context(), tc.statement)
				require.Error(t, cause)
				err = fmt.Errorf("failed to retrieve chunks: %w", cause)
			}

			assert.Equal(t, tc.want, errs.From(errs.Classify(err)))
		})
	}
}
