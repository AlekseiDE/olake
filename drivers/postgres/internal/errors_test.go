package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// statement fails on the server with the error classified; without one, a canceled context is.
		statement string
		want      errs.Failure
	}{
		{
			name:      "a SQLSTATE in the table takes its category",
			statement: "SELECT * FROM missing",
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "42P01",
				Component:    "postgres",
			},
		},
		{
			name:      "a SQLSTATE outside the table stays unclassified with its code",
			statement: "SELECT 1/0",
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "22012",
				Component:    "postgres",
			},
		},
		{
			name: "an error that is not PostgreSQL's is left to the shared rules",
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
				cause = postgrestest.Exec(t.Context(), testhandler.New(t).Database(postgrestest.Source), tc.statement)
				require.Error(t, cause)
			}

			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}
