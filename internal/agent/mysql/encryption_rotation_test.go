// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
	mysqldriver "github.com/go-sql-driver/mysql"
)

type rotationConnector struct {
	groupTestConnector
	statements []string
	fail       string
	connects   int
	closed     int
}

func (c *rotationConnector) Close() error { c.closed++; return nil }

func (c *rotationConnector) Connect(context.Context) (driver.Conn, error) {
	c.connects++
	return c, nil
}
func (c *rotationConnector) ExecContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Result, error) {
	c.statements = append(c.statements, q)
	if q == c.fail {
		return nil, &mysqldriver.MySQLError{Number: 3785, Message: "failed to re-encrypt log file binlog.000002"}
	}
	return driver.RowsAffected(0), nil
}
func TestRotationPinnedSessionAndFences(t *testing.T) {
	for _, topology := range []string{"single", "primary", "secondary", "galera"} {
		for _, fail := range []bool{false, true} {
			t.Run(topology+map[bool]string{false: "/success", true: "/failure"}[fail], func(t *testing.T) {
				s := coreTestSpec()
				c := &rotationConnector{groupTestConnector: groupTestConnector{t: t}}
				want := []string{"ALTER INSTANCE ROTATE INNODB MASTER KEY", "ALTER INSTANCE ROTATE BINLOG MASTER KEY"}
				switch topology {
				case "primary", "secondary":
					s.GroupReplication = &myspec.GroupReplication{}
					role := "PRIMARY"
					if topology == "secondary" {
						role = "SECONDARY"
					}
					c.queries = []groupQuery{{contains: "SELECT MEMBER_ROLE", values: []driver.Value{role}}}
					if topology == "secondary" {
						want = want[1:]
					}
				case "galera":
					s.Galera = &myspec.Galera{}
					c.queries = []groupQuery{{contains: "@@SESSION.wsrep_on", values: []driver.Value{true}}}
					want = append([]string{"SET SESSION wsrep_on=OFF"}, append(want, "ALTER INSTANCE ROTATE GCACHE MASTER KEY", "SET SESSION wsrep_on=ON")...)
				}
				if fail {
					c.fail = "ALTER INSTANCE ROTATE BINLOG MASTER KEY"
				}
				db := sql.OpenDB(c)
				defer db.Close()
				err := rotateEncryptionKeys(t.Context(), db, s)
				if (err != nil) != fail {
					t.Fatal(err)
				}
				if fail {
					if !strings.Contains(rotationDiagnostic(err), "3785") || !strings.Contains(rotationDiagnostic(err), "binlog.000002") {
						t.Fatal("native diagnostic lost", err)
					}
					for i, q := range want {
						if q == c.fail {
							want = want[:i+1]
							break
						}
					}
					if topology == "galera" {
						want = append(want, "SET SESSION wsrep_on=ON")
					}
				}
				if strings.Join(c.statements, ";") != strings.Join(want, ";") {
					t.Fatalf("got %v want %v", c.statements, want)
				}
				if c.connects != 1 {
					t.Fatalf("rotation used %d sessions", c.connects)
				}
			})
		}
	}
}
func TestRotationDiagnosticBoundedRedacted(t *testing.T) {
	got := rotationDiagnostic(errors.New("password=synthetic-credential " + strings.Repeat("x", 2000)))
	if len(got) > 768 || strings.Contains(got, "synthetic-credential") {
		t.Fatal("unsafe diagnostic", got)
	}
}

func TestRotationDiscardsSessionWhenRestorationFails(t *testing.T) {
	c := &rotationConnector{groupTestConnector: groupTestConnector{t: t, queries: []groupQuery{{contains: "@@SESSION.wsrep_on", values: []driver.Value{true}}}}, fail: "SET SESSION wsrep_on=ON"}
	db := sql.OpenDB(c)
	defer db.Close()
	s := coreTestSpec()
	s.Galera = &myspec.Galera{}
	err := rotateEncryptionKeys(t.Context(), db, s)
	if err == nil || !strings.Contains(err.Error(), "restore wsrep_on") || c.closed != 1 {
		t.Fatalf("unsafe session returned to pool: err=%v closed=%d", err, c.closed)
	}
}
