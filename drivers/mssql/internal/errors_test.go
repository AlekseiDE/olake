package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/errs"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// statement fails on the server with the error classified; without one, a canceled context is.
		statement string
		want      errs.Failure
	}{
		{
			name:      "an error number in the table takes its category",
			statement: "SELECT * FROM dbo.missing",
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "208",
				Component:    "mssql",
			},
		},
		{
			name:      "an error number outside the table stays unclassified with its code",
			statement: "THROW 50001, 'olake test failure', 1",
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "50001",
				Component:    "mssql",
			},
		},
		{
			name: "an error that is not SQL Server's is left to the shared rules",
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := context.Canceled
			if tc.statement != "" {
				_, cause = standardSource(t).client.ExecContext(t.Context(), tc.statement)
				require.Error(t, cause)
			}

			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}
