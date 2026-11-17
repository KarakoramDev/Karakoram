// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

// Isolate native bootstrap execution, not the HTTP route or configuration
// transport. The pending marker represents the encrypted initdb wrapper's proof.
type bootstrapStatusEngine struct {
	*Runner
	publish bool
	applied chan struct{}
	handler chan http.Handler
	once    sync.Once
	node    *agent.Node
}

func (e *bootstrapStatusEngine) Apply(context.Context, *agent.Node, agentapi.MemberConfig) ([]string, error) {
	e.once.Do(func() { close(e.applied) })
	if !e.publish {
		return nil, errors.New("encrypted PostgreSQL bootstrap failed")
	}
	return nil, nil
}
func (e *bootstrapStatusEngine) Routes(mux *http.ServeMux, n *agent.Node) {
	e.Runner.Routes(mux, n)
	e.node = n
	e.handler <- mux
}
func (*bootstrapStatusEngine) Shutdown(context.Context, *agent.Node) error { return nil }
func (*bootstrapStatusEngine) Version(context.Context) string              { return "18.6.1" }

func TestEncryptionBootstrapHTTPStatus(t *testing.T) {
	for _, topology := range []string{pgspec.TopologySingle, pgspec.TopologyHA} {
		for _, publish := range []bool{false, true} {
			for _, terminal := range []bool{false, true} {
				name := topology + "/" + map[bool]string{false: "unpublished-first-apply", true: "published-config"}[publish] + "/" + map[bool]string{false: "retryable", true: "terminal"}[terminal]
				t.Run(name, func(t *testing.T) {
					dir := t.TempDir()
					p := dataPaths(dir)
					if err := os.MkdirAll(p.root, 0700); err != nil {
						t.Fatal(err)
					}
					state, function := "XX000", "pg_tde_create_key"
					if terminal {
						state, function = "42883", "ParseFuncOrColumn"
					}
					for name, body := range map[string]string{
						encryptionBootstrapPending:         "true\n",
						"encryption-bootstrap.stage":       "principal-key-setup\n",
						"encryption-bootstrap.exit":        "3\n",
						"encryption-bootstrap-native.json": `{"state_code":"` + state + `","error_severity":"ERROR","func_name":"` + function + `","message":"function pg_tde_missing() does not exist"}` + "\n",
					} {
						if err := os.WriteFile(filepath.Join(p.root, name), []byte(body), 0600); err != nil {
							t.Fatal(err)
						}
					}
					s := encryptedSpec()
					s.Topology = topology
					if topology == pgspec.TopologyHA {
						s.CAPEM, s.ServerCert = testTLS(t)
						s.Peers = []pgspec.Peer{{Name: s.Member, Host: "localhost", Etcd: "voter"}}
						s.Etcd = &pgspec.Etcd{State: "new", Token: "test", InitialCluster: s.Member + "=https://localhost:2380"}
					}
					raw, err := json.Marshal(s)
					if err != nil {
						t.Fatal(err)
					}
					var decoded pgspec.Spec
					if err = json.Unmarshal(raw, &decoded); err != nil || decoded.Encryption != nil {
						t.Fatal("fixture did not exercise serialized agent-local encryption")
					}
					_, cert := testTLS(t)
					// The toolkit fixture bypasses key acquisition; status must depend on
					// durable local bootstrap provenance, not a live broker or TDE pointer.
					config := agentapi.MemberConfig{Engine: pgspec.Engine, Cluster: "test", Member: s.Member, EngineSpec: raw, DesiredProcesses: []string{}, AgentTLS: agentapi.Certificate{CertPEM: cert.CertPEM, KeyPEM: cert.KeyPEM}}
					cp := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path == "/internal/agent/v1/config" {
							_ = json.NewEncoder(w).Encode(config)
							return
						}
						w.WriteHeader(http.StatusNoContent)
					}))
					defer cp.Close()
					ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cp.Certificate().Raw})
					e := &bootstrapStatusEngine{Runner: New(), publish: publish, applied: make(chan struct{}), handler: make(chan http.Handler, 1)}
					// A prior retryable seed diagnostic must never displace the
					// active local bootstrap's deterministic terminal evidence.
					e.bootstrapError = "encrypted PostgreSQL bootstrap failed at replica-metadata; category=metadata-session-error; origin=local-seed-wrapper"
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					defer cancel()
					done := make(chan error, 1)
					go func() {
						done <- agent.Run(ctx, agent.Options{Engine: pgspec.Engine, ControlPlaneURL: cp.URL, InternalCAPEM: string(ca), Cluster: config.Cluster, Member: config.Member, Token: "test-access", DataDir: dir, Listen: "127.0.0.1:0", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, e)
					}()
					defer func() {
						cancel()
						if err := <-done; err != nil {
							t.Error(err)
						}
					}()
					var handler http.Handler
					select {
					case handler = <-e.handler:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					select {
					case <-e.applied:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					if err := e.node.WithLock(ctx, func(n *agent.Node) error {
						if (len(n.Config().EngineSpec) > 0) != publish {
							return errors.New("fixture published configuration despite failed first apply")
						}
						if publish {
							_, err := decodeSpec(n.Config())
							return err
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/postgres/status", strings.NewReader("{}")))
					var status pgspec.StatusResponse
					if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &status) != nil {
						t.Fatalf("status HTTP %d: %s", response.Code, response.Body.String())
					}
					if status.Running || status.BootstrapFailed != terminal || !strings.Contains(status.BootstrapError, "principal-key-setup") || !strings.Contains(status.BootstrapError, "SQLSTATE "+state) {
						t.Fatalf("bootstrap diagnostic missing: %+v", status)
					}
					_, err = os.Stat(filepath.Join(p.root, "encryption-bootstrap-terminal.json"))
					if terminal && err != nil || !terminal && !os.IsNotExist(err) {
						t.Fatalf("terminal receipt disagrees with native evidence: %v", err)
					}
				})
			}
		}
	}
}
