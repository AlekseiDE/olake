// Package db2test gives each unit test its own schema in the database of the DB2 server the integration suites share.
package db2test

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	_ "github.com/ibmdb/go_ibm_db" // registers the go_ibm_db database/sql driver the source connects with

	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

// Database, Username and Password are those of drivers/db2/docker-compose.yml, whose server the integration suites share.
const (
	Database = "TESTDB"
	Username = "db2inst1"
	Password = "secret1234"
	port     = 50000
)

// Source gives each test its own schema in the shared database, since creating a DB2 database takes minutes.
// The schema keeps the test id's lower case, so SQL must quote it.
var Source testhandler.Source = db2Source{}

var db2Service = &testhandler.Service{
	Container: "db2-test",
	Port:      port,
	Target:    "olake.db2.start",
	Ready: func(ctx context.Context, _ *testhandler.Service) error {
		return Exec(ctx, "SELECT 1 FROM SYSIBM.SYSDUMMY1")
	},
}

type db2Source struct{}

func (db2Source) Service() *testhandler.Service {
	return db2Service
}

func (db2Source) Create(ctx context.Context, schema string) error {
	return Exec(ctx, `CREATE SCHEMA "`+schema+`"`)
}

// Drop drops the schema's tables, views, aliases and types in one round trip, then the schema, which DB2 drops only when empty.
func (db2Source) Drop(ctx context.Context, schema string) error {
	return Exec(ctx, `BEGIN
		FOR object AS SELECT TABNAME, TYPE FROM SYSCAT.TABLES WHERE TABSCHEMA = '`+schema+`' DO
			EXECUTE IMMEDIATE 'DROP ' || CASE object.TYPE WHEN 'V' THEN 'VIEW' WHEN 'A' THEN 'ALIAS' ELSE 'TABLE' END ||
				' "`+schema+`"."' || object.TABNAME || '"';
		END FOR;
		FOR type AS SELECT TYPENAME FROM SYSCAT.DATATYPES WHERE TYPESCHEMA = '`+schema+`' DO
			EXECUTE IMMEDIATE 'DROP TYPE "`+schema+`"."' || type.TYPENAME || '"';
		END FOR;
		IF EXISTS (SELECT 1 FROM SYSCAT.SCHEMATA WHERE SCHEMANAME = '`+schema+`') THEN
			EXECUTE IMMEDIATE 'DROP SCHEMA "`+schema+`" RESTRICT';
		END IF;
	END`)
}

// connect opens one pool for the whole test run: DB2 stops the database with its last connection, and a start takes seconds.
var connect = sync.OnceValues(func() (*sql.DB, error) {
	return sql.Open("go_ibm_db", fmt.Sprintf("HOSTNAME=%s;PORT=%d;DATABASE=%s;UID=%s;PWD=%s;",
		testhandler.Host, port, Database, Username, Password))
})

// Exec runs statements in order against the shared database, each committed on its own.
func Exec(ctx context.Context, statements ...string) error {
	db, err := connect()
	if err != nil {
		return err
	}
	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
