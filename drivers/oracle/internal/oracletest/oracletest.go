// Package oracletest gives each unit test its own user, and so its own schema, on the Oracle server the integration suites share.
package oracletest

import (
	"context"
	"database/sql"
	"time"

	go_ora "github.com/sijms/go-ora/v2"

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

const (
	// ServiceName is the pluggable database drivers/oracle/docker-compose.yml creates, whose server the integration suites share.
	ServiceName = "ORCL"
	// Password is the SYSTEM password of drivers/oracle/docker-compose.yml, which each test's user gets too.
	Password = "secret1234"
)

// Source gives each test a user of its own: an Oracle user is its schema. The user keeps the test id's
// lower case, so SQL must quote it, as the driver quotes its username.
var Source testhandler.Source = oracleSource{}

var oracleService = &testhandler.Service{
	Container: "oracle-23c",
	Port:      1521,
	Target:    "olake.oracle.start",
	Ready: func(ctx context.Context, s *testhandler.Service) error {
		return exec(ctx, s, "SELECT 1 FROM dual")
	},
}

type oracleSource struct{}

func (oracleSource) Service() *testhandler.Service {
	return oracleService
}

// Create makes the user with what the driver needs, a session and tables, and synonyms for a test to read through.
// DBMS_PARALLEL_EXECUTE needs CREATE JOB only to run a task, which the driver never does.
func (oracleSource) Create(ctx context.Context, user string) error {
	return Exec(ctx,
		`CREATE USER "`+user+`" IDENTIFIED BY "`+Password+`" DEFAULT TABLESPACE USERS QUOTA UNLIMITED ON USERS`,
		`GRANT CREATE SESSION, CREATE TABLE, CREATE SYNONYM TO "`+user+`"`,
	)
}

// Drop ends the user's sessions and drops it with its schema. A killed session takes a moment to end, hence the retries.
func (oracleSource) Drop(ctx context.Context, user string) error {
	var err error
	for range 20 {
		if err = KillSessions(ctx, user); err == nil {
			err = Exec(ctx, `BEGIN
				FOR u IN (SELECT username FROM dba_users WHERE username = '`+user+`') LOOP
					EXECUTE IMMEDIATE 'DROP USER "`+user+`" CASCADE';
				END LOOP;
			END;`)
		}
		if err == nil || ctx.Err() != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
	return err
}

// KillSessions ends the user's sessions, as an administrator does to a running sync.
func KillSessions(ctx context.Context, user string) error {
	return Exec(ctx, `BEGIN
		FOR s IN (SELECT sid, serial# AS serial FROM v$session WHERE username = '`+user+`') LOOP
			EXECUTE IMMEDIATE 'ALTER SYSTEM KILL SESSION ''' || s.sid || ',' || s.serial || ''' IMMEDIATE';
		END LOOP;
	END;`)
}

// Exec runs statements in order as SYSTEM in the shared pluggable database.
func Exec(ctx context.Context, statements ...string) error {
	return exec(ctx, oracleService, statements...)
}

// exec takes the service as an argument: Ready sits in oracleService's initializer, which cannot refer to itself.
func exec(ctx context.Context, s *testhandler.Service, statements ...string) error {
	db, err := sql.Open("oracle", go_ora.BuildUrl(testhandler.Host, s.Port, ServiceName, "SYSTEM", Password, nil))
	if err != nil {
		return err
	}
	defer db.Close()
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
