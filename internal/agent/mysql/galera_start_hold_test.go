// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package mysql

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

const startHoldTestUUID = "826914cc-cd20-11f1-b4c4-6ac2787ad4af"

func startHoldTestMember(t *testing.T) (myspec.Spec, paths, string) {
	t.Helper()
	s := testGaleraSpec()
	s.Galera.Bootstrap = false
	dir := t.TempDir()
	p := dataPaths(dir)
	for _, d := range []string{p.root, filepath.Join(p.data, "mysql")} {
		if err := privateDir(d); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]any{
		"initialized.json":    myspec.DataIdentity{Initialized: true, FormationEpoch: 1},
		"sst-authorized.json": galeraIdentity{ClusterName: s.Galera.ClusterName, Member: s.Member, FormationEpoch: 1, StateUUID: startHoldTestUUID},
	} {
		if err := durableJSON(filepath.Join(p.root, name), value); err != nil {
			t.Fatal(err)
		}
	}
	if err := durableText(filepath.Join(p.data, "grastate.dat"), "# GALERA saved state\nversion: 2.1\nuuid:    "+startHoldTestUUID+"\nseqno:   42\nsafe_to_bootstrap: 1\n"); err != nil {
		t.Fatal(err)
	}
	return s, p, dir
}

func TestGaleraStartHoldColdObservation(t *testing.T) {
	for _, scenario := range []string{"stopped", "running", "fresh", "single", "group", "proxy", "no history", "uuid receipt", "unknown seqno", "zero uuid"} {
		t.Run(scenario, func(t *testing.T) {
			s, p, _ := startHoldTestMember(t)
			pid := 0
			switch scenario {
			case "running":
				pid = 123
			case "fresh":
				if err := durableJSON(filepath.Join(p.root, "initialized.json"), myspec.DataIdentity{}); err != nil {
					t.Fatal(err)
				}
			case "single", "group":
				s.Galera = nil
				s.Topology = myspec.TopologySingle
				if scenario == "group" {
					s.Topology = myspec.TopologyGroup
				}
			case "proxy":
				s.Role = myspec.RoleProxy
			case "no history", "uuid receipt":
				if err := os.Remove(filepath.Join(p.data, "grastate.dat")); err != nil {
					t.Fatal(err)
				}
				if scenario == "uuid receipt" {
					if err := durableText(filepath.Join(p.root, "galera-state-uuid"), startHoldTestUUID+"\n"); err != nil {
						t.Fatal(err)
					}
				}
			case "unknown seqno", "zero uuid":
				uuid := startHoldTestUUID
				if scenario == "zero uuid" {
					uuid = galeraTransferRequiredUUID
				}
				if err := durableText(filepath.Join(p.data, "grastate.dat"), "uuid: "+uuid+"\nseqno: -1\nsafe_to_bootstrap: nonsense\n"); err != nil {
					t.Fatal(err)
				}
			}
			e := New()
			hold, err := e.checkGaleraStartHold(s, p, pid)
			want := scenario == "stopped" || scenario == "uuid receipt" || scenario == "unknown seqno"
			if err != nil || (hold != nil) != want {
				t.Fatalf("hold=%+v want=%t err=%v", hold, want, err)
			}
			if scenario == "stopped" && (hold.Position != startHoldTestUUID+":42" || !hold.SafeToBootstrap || hold.Reason != "agent-restart" || hold.At.IsZero()) {
				t.Fatalf("lost saved state: %+v", hold)
			}
			if (scenario == "unknown seqno" || scenario == "uuid receipt") && hold.Position != "" {
				t.Fatal("manufactured known position")
			}
			if err := clearGaleraStartHold(p); err != nil {
				t.Fatal(err)
			}
			// A running first observation or admitted hold must not be fenced
			// again by later Apply passes when the process is stopped.
			if later, err := e.checkGaleraStartHold(s, p, 0); err != nil || later != nil {
				t.Fatalf("repeated cold observation: %+v %v", later, err)
			}
		})
	}
}

func TestGaleraStartHoldRetriesFailedObservation(t *testing.T) {
	s, p, _ := startHoldTestMember(t)
	e := New()
	if err := os.WriteFile(filepath.Join(p.root, "initialized.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.checkGaleraStartHold(s, p, 0); err == nil || e.startHoldChecked {
		t.Fatal("failed observation consumed first-Apply check")
	}
	if err := durableJSON(filepath.Join(p.root, "initialized.json"), myspec.DataIdentity{Initialized: true}); err != nil {
		t.Fatal(err)
	}
	if hold, err := e.checkGaleraStartHold(s, p, 0); err != nil || hold == nil {
		t.Fatalf("repaired observation not held: %+v %v", hold, err)
	}
}

func TestGaleraStartHoldSurvivesAnotherAgentRestart(t *testing.T) {
	s, p, _ := startHoldTestMember(t)
	if _, err := New().checkGaleraStartHold(s, p, 0); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(p.root, galeraStartHoldMarker))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(p.data, "grastate.dat")); err != nil {
		t.Fatal(err)
	}
	if _, err := New().checkGaleraStartHold(s, p, 0); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(filepath.Join(p.root, galeraStartHoldMarker))
	if err != nil || string(after) != string(before) {
		t.Fatalf("restart changed durable hold without history: %v", err)
	}
}

func TestGaleraStartHoldBeforeStartAdmission(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		s, p, dir := startHoldTestMember(t)
		e := &Runner{current: s, dir: dir}
		if _, err := e.checkGaleraStartHold(s, p, 0); err != nil {
			t.Fatal(err)
		}
		if refuse {
			if err := os.Remove(filepath.Join(p.root, "sst-authorized.json")); err != nil {
				t.Fatal(err)
			}
		}
		if err := e.BeforeStart(t.Context(), nil, "proxysql"); err != nil {
			t.Fatal(err)
		}
		if hold, err := readGaleraStartHold(p); err != nil || hold == nil {
			t.Fatal("unrelated process cleared hold")
		}
		err := e.BeforeStart(t.Context(), nil, "mysqld")
		if (err != nil) != refuse {
			t.Fatalf("refuse=%t start=%v", refuse, err)
		}
		hold, err := readGaleraStartHold(p)
		if err != nil || (hold != nil) != refuse {
			t.Fatalf("refuse=%t hold=%+v err=%v", refuse, hold, err)
		}
	}
}

func TestGaleraStartHoldReadinessAndStatus(t *testing.T) {
	s, p, dir := startHoldTestMember(t)
	e := &Runner{current: s, dir: dir}
	if _, err := e.checkGaleraStartHold(s, p, 0); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := durableJSON(filepath.Join(dir, "karakoram", "config.json"), agentapi.MemberConfig{Engine: "mysql", Member: s.Member, Role: s.Role, EngineSpec: raw, DesiredProcesses: []string{"mysqld"}}); err != nil {
		t.Fatal(err)
	}
	if err := New().Readiness(t.Context(), agent.Options{DataDir: dir}, nil); err != nil {
		t.Fatalf("held platform deploy not ready: %v", err)
	}
	_, err = e.status(t.Context())
	if err == nil {
		t.Fatal("held member reported healthy")
	}
	for _, text := range []string{"held stopped after agent restart", "control-plane rejoin admission or full-outage bootstrap", startHoldTestUUID + ":42", "safe_to_bootstrap=true"} {
		if !strings.Contains(err.Error(), text) {
			t.Fatalf("missing %q in status: %v", text, err)
		}
	}
	if err := durableText(filepath.Join(p.data, "grastate.dat"), "uuid: "+galeraTransferRequiredUUID+"\nseqno: -1\nsafe_to_bootstrap: 0\n"); err != nil {
		t.Fatal(err)
	}
	status, err := e.status(t.Context())
	if err != nil || !status.GaleraEvicted {
		t.Fatalf("hold concealed proven eviction: %+v %v", status, err)
	}
}

// Use the production agent to supply Node, rooted writes and supervisor state;
// override only binary-version discovery. Held Apply never needs native binaries.
type startHoldTestRunner struct{ *Runner }

func (*startHoldTestRunner) Version(context.Context) string { return "start-hold-test" }

func TestGaleraStartHoldApplyAndExplicitStopStart(t *testing.T) {
	s, p, dir := startHoldTestMember(t)
	var config agentapi.MemberConfig
	cp := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/internal/agent/v1/config" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(config)
	}))
	defer cp.Close()
	pair := cp.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pair.Certificate[0]}))
	keyPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}))
	s.CAPEM = certPEM
	s.ServerCert = &myspec.Certificate{CertPEM: certPEM, KeyPEM: keyPEM}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	config = agentapi.MemberConfig{Cluster: "start-hold-test", Member: s.Member, Engine: "mysql", Role: s.Role, EngineSpec: raw, DesiredProcesses: []string{"mysqld"}, ConfigVersion: 1, AgentTLS: agentapi.Certificate{CertPEM: certPEM, KeyPEM: keyPEM}}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	client, err := agentapi.NewClient(agentapi.ClientOptions{BaseURL: "https://" + address, Token: "start-hold-test", CAPEM: []byte(certPEM), Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	runner := &startHoldTestRunner{New()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- agent.Run(ctx, agent.Options{ControlPlaneURL: cp.URL, InternalCAPEM: certPEM, Token: "start-hold-test", Cluster: config.Cluster, Member: s.Member, DataDir: dir, Listen: address, Engine: "mysql", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, runner)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := client.Status(t.Context())
		if err == nil && status.ConfigVersion == 1 && status.Error == "" {
			if status.Processes["mysqld"].PID != 0 || status.Processes["mysqld"].Restarts != 0 {
				t.Fatal("held Apply launched mysqld")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("held Apply not acknowledged: status=%+v err=%v", status, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := client.Reload(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := client.Process(t.Context(), agentapi.ProcessAction{Process: "mysqld", Action: "stop", RequestID: "hold-stop"}); err != nil {
		t.Fatalf("hold blocked explicit stop: %v", err)
	}
	if hold, err := readGaleraStartHold(p); err != nil || hold == nil {
		t.Fatal("config pull or explicit stop cleared hold")
	}
	// Configure a harmless supervised process under the production action lock;
	// only the executable is fake, so explicit start still traverses BeforeStart.
	runner.mu.RLock()
	node := runner.node
	runner.mu.RUnlock()
	if err := node.WithLock(t.Context(), func(n *agent.Node) error {
		return n.Configure("mysqld", agent.ProcessSpec{Binary: "/bin/sleep", Args: []string{"60"}, Dir: p.root})
	}); err != nil {
		t.Fatal(err)
	}
	if err := client.Process(t.Context(), agentapi.ProcessAction{Process: "mysqld", Action: "start", RequestID: "hold-start"}); err != nil {
		t.Fatalf("hold blocked explicit start: %v", err)
	}
	if hold, err := readGaleraStartHold(p); err != nil || hold != nil {
		t.Fatalf("explicit start retained hold: %+v %v", hold, err)
	}
}
