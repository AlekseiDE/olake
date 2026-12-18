package driver

import (
	"context"
	"fmt"
	"testing"

	binlogmysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/utils/errs"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// statement fails on the server with the error classified; without one, cause is.
		statement string
		cause     error
		want      errs.Failure
	}{
		{
			name:      "a server error number in the table takes its category",
			statement: "SELECT * FROM missing",
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "1146",
				Component:    "mysql",
			},
		},
		{
			name:      "a server error number outside the table stays unclassified with its number",
			statement: "SIGNAL SQLSTATE '45000'",
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "1644",
				Component:    "mysql",
			},
		},
		{
			name: "a binlog stream error takes the category of its number",
			cause: &binlogmysql.MyError{
				Code:    1236,
				Message: "Could not find first log file name in binary log index file",
				State:   "HY000",
			},
			want: errs.Failure{
				Category:     errs.CDCPositionLost,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "1236",
				Component:    "mysql",
			},
		},
		{
			name:  "a connection that died mid-request is unreachable",
			cause: mysql.ErrInvalidConn,
			want: errs.Failure{
				Category:     errs.NetworkUnreachable,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "invalid_connection",
				Component:    "mysql",
			},
		},
		{
			name:  "an error that is not MySQL's is left to the shared rules",
			cause: context.Canceled,
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := tc.cause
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
