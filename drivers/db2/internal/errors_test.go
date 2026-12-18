package driver

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/utils/errs"
	go_ibm_db "github.com/ibmdb/go_ibm_db"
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
			name: "an SQLCODE that splits its SQLSTATE decides the category, the SQLSTATE stays the code",
			err: fmt.Errorf("failed to ping db2: %w", &go_ibm_db.Error{APIName: "SQLDriverConnect", Diag: []go_ibm_db.DiagRecord{
				{State: "08001", NativeError: -30082, Message: "SQL30082N Security processing failed"},
			}}),
			want: errs.Failure{
				Category:     errs.AuthFailed,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "08001",
				Component:    "db2",
			},
		},
		{
			name:      "a mapped SQLSTATE names its category",
			statement: `SELECT * FROM "%[1]s".MISSING`,
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "42S02",
				Component:    "db2",
			},
		},
		{
			name: "records without a state or with an unmapped one give way to the real cause behind them",
			err: &go_ibm_db.Error{APIName: "SQLFetch", Diag: []go_ibm_db.DiagRecord{
				{State: "", Message: "general record"},
				{State: "01000", Message: "SQL0000W warning"},
				{State: "40001", NativeError: -911, Message: "SQL0911N rolled back because of a deadlock"},
			}},
			want: errs.Failure{
				Category:     errs.ConcurrencyConflict,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "40001",
				Component:    "db2",
			},
		},
		{
			name:      "an unmapped SQLSTATE of the server stays unclassified with its code",
			statement: `BEGIN SIGNAL SQLSTATE '75001' SET MESSAGE_TEXT = 'olake test failure'; END`,
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "75001",
				Component:    "db2",
			},
		},
		{
			name: "records with unmapped states stay unclassified with the first state as their code",
			err: &go_ibm_db.Error{APIName: "SQLExecute", Diag: []go_ibm_db.DiagRecord{
				{State: "", Message: "general record"},
				{State: "0A000", Message: "SQL0270N function not supported"},
				{State: "55019", Message: "SQL0150N not allowed on this object"},
			}},
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "0A000",
				Component:    "db2",
			},
		},
		{
			name: "a DB2 error without diagnostics is left to the shared rules, which see the cause it wraps",
			err:  fmt.Errorf("%w: %w", &go_ibm_db.Error{APIName: "SQLDriverConnect"}, context.DeadlineExceeded),
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
		{
			name: "an error that is not DB2's is left to the shared rules",
			err:  fmt.Errorf("failed to ping db2: %w", context.Canceled),
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.err
			if tc.statement != "" {
				driver, schema := testDB2(t)
				_, cause := driver.client.ExecContext(t.Context(), strings.ReplaceAll(tc.statement, "%[1]s", schema))
				require.Error(t, cause)
				err = fmt.Errorf("failed to query column metadata: %w", cause)
			}

			assert.Equal(t, tc.want, errs.From(errs.Classify(err)))
		})
	}
}
