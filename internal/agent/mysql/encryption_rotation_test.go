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
				request := myspec.EncryptionRotationRequest{}
				switch topology {
				case "primary", "secondary":
					s.GroupReplication = &myspec.GroupReplication{}
					request.ExpectedServerUUID = "server-1"
					request.RotateInnoDB = topology == "primary"
					if request.RotateInnoDB {
						c.queries = []groupQuery{
							{contains: "SELECT MEMBER_ROLE", values: []driver.Value{"PRIMARY"}},
							{contains: "@@GLOBAL.gtid_executed", values: []driver.Value{"group:1-9"}},
						}
					}
					if topology == "secondary" {
						want = want[1:]
					}
				case "galera":
					s.Galera = &myspec.Galera{}
					c.queries = []groupQuery{{contains: "@@SESSION.wsrep_on", values: []driver.Value{true}}}
					want = append([]string{"SET SESSION wsrep_on=OFF"}, append(want, "ALTER INSTANCE ROTATE GCACHE MASTER KEY", "SET SESSION wsrep_on=ON")...)
				}
				c.queries = append([]groupQuery{{contains: "@@server_uuid", values: []driver.Value{"server-1"}}}, c.queries...)
				if fail {
					c.fail = "ALTER INSTANCE ROTATE BINLOG MASTER KEY"
				}
				db := sql.OpenDB(c)
				defer db.Close()
				response, err := rotateEncryptionKeys(t.Context(), db, s, request)
				if (err != nil) != fail {
					t.Fatal(err)
				}
				if response.ServerUUID != "server-1" || response.InnoDBRotated != (topology != "secondary") {
					t.Fatalf("incorrect execution receipt: %+v", response)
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
	c := &rotationConnector{groupTestConnector: groupTestConnector{t: t, queries: []groupQuery{{contains: "@@server_uuid", values: []driver.Value{"server-1"}}, {contains: "@@SESSION.wsrep_on", values: []driver.Value{true}}}}, fail: "SET SESSION wsrep_on=ON"}
	db := sql.OpenDB(c)
	defer db.Close()
	s := coreTestSpec()
	s.Galera = &myspec.Galera{}
	_, err := rotateEncryptionKeys(t.Context(), db, s, myspec.EncryptionRotationRequest{})
	if err == nil || !strings.Contains(err.Error(), "restore wsrep_on") || c.closed != 1 {
		t.Fatalf("unsafe session returned to pool: err=%v closed=%d", err, c.closed)
	}
}

func TestRotationDesignatedPrimaryChanged(t *testing.T) {
	s := coreTestSpec()
	s.GroupReplication = &myspec.GroupReplication{}
	c := &rotationConnector{groupTestConnector: groupTestConnector{t: t, queries: []groupQuery{
		{contains: "@@server_uuid", values: []driver.Value{"server-1"}},
		{contains: "SELECT MEMBER_ROLE", values: []driver.Value{"SECONDARY"}},
	}}}
	db := sql.OpenDB(c)
	defer db.Close()
	response, err := rotateEncryptionKeys(t.Context(), db, s, myspec.EncryptionRotationRequest{ExpectedServerUUID: "server-1", RotateInnoDB: true})
	if err == nil || !strings.Contains(err.Error(), "not PRIMARY") || response.InnoDBRotated || response.ServerUUID != "server-1" || len(c.statements) != 0 {
		t.Fatalf("leadership change accepted: response=%+v err=%v statements=%v", response, err, c.statements)
	}
}

func TestRotationRejectsChangedServerIdentity(t *testing.T) {
	s := coreTestSpec()
	s.GroupReplication = &myspec.GroupReplication{}
	c := &rotationConnector{groupTestConnector: groupTestConnector{t: t, queries: []groupQuery{
		{contains: "@@server_uuid", values: []driver.Value{"replacement-server"}},
	}}}
	db := sql.OpenDB(c)
	defer db.Close()
	response, err := rotateEncryptionKeys(t.Context(), db, s, myspec.EncryptionRotationRequest{ExpectedServerUUID: "designated-server", RotateInnoDB: true})
	if err == nil || !strings.Contains(err.Error(), "server identity changed") || response.InnoDBRotated || response.ServerUUID != "replacement-server" || len(c.statements) != 0 {
		t.Fatalf("replacement identity accepted: response=%+v err=%v statements=%v", response, err, c.statements)
	}
}

func TestRotationBarrierRejectsDelayedOrFailedApplier(t *testing.T) {
	for _, failure := range []string{"delayed", "applier", "healthy"} {
		t.Run(failure, func(t *testing.T) {
			s := coreTestSpec()
			s.GroupReplication = &myspec.GroupReplication{}
			timeout := int64(0)
			if failure != "healthy" {
				timeout = 1
			}
			queries := []groupQuery{
				{contains: "@@server_uuid", values: []driver.Value{"server-2"}},
				{contains: "WAIT_FOR_EXECUTED_GTID_SET", values: []driver.Value{timeout}},
			}
			if failure == "applier" {
				queries = append(queries, groupQuery{contains: "replication_applier_status_by_worker", values: []driver.Value{int64(1290), "native applier failure"}})
			} else {
				queries = append(queries, groupQuery{contains: "replication_applier_status_by_worker"})
			}
			c := &rotationConnector{groupTestConnector: groupTestConnector{t: t, queries: queries}}
			db := sql.OpenDB(c)
			defer db.Close()
			response, err := rotateEncryptionKeys(t.Context(), db, s, myspec.EncryptionRotationRequest{ExpectedServerUUID: "server-2", BarrierGTID: "group:1-9"})
			if (err != nil) != (failure != "healthy") || len(c.statements) != 0 || response.InnoDBRotated {
				t.Fatalf("incorrect verification result: response=%+v err=%v statements=%v", response, err, c.statements)
			}
			if failure == "delayed" && !strings.Contains(err.Error(), "timed out") {
				t.Fatal(err)
			}
			if failure == "applier" && !strings.Contains(err.Error(), "1290: native applier failure") {
				t.Fatal(err)
			}
		})
	}
}
