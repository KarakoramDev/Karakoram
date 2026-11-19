// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package postgres

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

func TestEtcdErrorDetail(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"gateway error", `{"error":"etcdserver: unhealthy cluster","code":14}`, "etcdserver: unhealthy cluster"},
		{"message preferred", `{"error":"fallback","message":"etcdserver: unhealthy cluster"}`, "etcdserver: unhealthy cluster"},
		{"controls", `{"message":" \nunsafe\ttext\u007f "}`, "unsafe text"},
		{"bounded", `{"message":"` + strings.Repeat("x", 300) + `"}`, strings.Repeat("x", 256)},
		{"malformed", `not JSON`, ""},
		{"wrong type", `{"error":7}`, ""},
		{"empty", `{}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := etcdErrorDetail([]byte(tc.body)); got != tc.want {
				t.Fatalf("detail = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInternalRequestEtcdError(t *testing.T) {
	s := testSpec()
	s.CAPEM, s.ServerCert = testTLS(t)
	pair, err := tls.X509KeyPair([]byte(s.ServerCert.CertPEM), []byte(s.ServerCert.KeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, path, body, want string }{
		{"gateway", "/v3/cluster/member/add", `{"error":"etcdserver: unhealthy cluster","code":14}`, "etcd returned HTTP 503: etcdserver: unhealthy cluster"},
		{"malformed", "/v3/cluster/member/add", "unparseable", "internal PostgreSQL service returned HTTP 503"},
		{"oversized", "/v3/cluster/member/add", `{"error":"` + strings.Repeat("x", 5000) + `"}`, "internal PostgreSQL service returned HTTP 503"},
		{"non-etcd", "/config", `{"error":"private service diagnostic"}`, "internal PostgreSQL service returned HTTP 503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != tc.path {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				}
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, tc.body)
			}))
			server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
			server.StartTLS()
			defer server.Close()
			host, port, _ := net.SplitHostPort(server.Listener.Addr().String())
			number, _ := strconv.Atoi(port)
			err := internalRequest(context.Background(), s, host, number, http.MethodPost, tc.path, map[string]any{}, nil, false)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

// Avoid provisioning processes while exercising real Node locking and config decoding.
type etcdErrorRouteEngine struct {
	*Runner
	ready chan http.Handler
	node  *agent.Node
}

func (e *etcdErrorRouteEngine) Apply(context.Context, *agent.Node, agentapi.MemberConfig) ([]string, error) {
	return nil, nil
}
func (e *etcdErrorRouteEngine) Routes(mux *http.ServeMux, n *agent.Node) {
	e.Runner.Routes(mux, n)
	e.node = n
	e.ready <- mux
}

func TestEtcdMemberErrorJSONAndClient(t *testing.T) {
	s := testSpec()
	s.Topology = pgspec.TopologyHA
	s.Peers = []pgspec.Peer{{Name: s.Member, Host: "127.0.0.1", Etcd: "voter"}}
	s.CAPEM, s.ServerCert = testTLS(t)
	pair, err := tls.X509KeyPair([]byte(s.ServerCert.CertPEM), []byte(s.ServerCert.KeyPEM))
	if err != nil {
		t.Fatal(err)
	}
	gateway := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v3/cluster/member/add" {
			t.Errorf("unexpected etcd request: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"etcdserver: unhealthy cluster","code":14}`)
	}))
	gateway.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	_ = gateway.Listener.Close()
	gateway.Listener, err = net.Listen("tcp", "127.0.0.1:2379")
	if err != nil {
		t.Fatal(err)
	}
	gateway.StartTLS()
	defer gateway.Close()
	s.Etcd = &pgspec.Etcd{Endpoints: []string{gateway.Listener.Addr().String()}}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	_, cert := testTLS(t)
	config := agentapi.MemberConfig{Engine: pgspec.Engine, Cluster: "test", Member: s.Member, EngineSpec: raw, AgentTLS: agentapi.Certificate{CertPEM: cert.CertPEM, KeyPEM: cert.KeyPEM}}
	cp := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/agent/v1/config" {
			_ = json.NewEncoder(w).Encode(config)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer cp.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cp.Certificate().Raw})
	e := &etcdErrorRouteEngine{Runner: New(), ready: make(chan http.Handler, 1)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- agent.Run(ctx, agent.Options{Engine: pgspec.Engine, ControlPlaneURL: cp.URL, InternalCAPEM: string(ca), Cluster: config.Cluster, Member: config.Member, Token: "test-bearer", DataDir: t.TempDir(), Listen: "127.0.0.1:0", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}, e)
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	var handler http.Handler
	select {
	case handler = <-e.ready:
	case <-ctx.Done():
		t.Fatal("agent routes were not initialized")
	}
	for {
		configured := false
		err := e.node.WithLock(ctx, func(n *agent.Node) error {
			configured = len(n.Config().EngineSpec) > 0
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if configured {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("agent configuration was not installed")
		case <-time.After(10 * time.Millisecond):
		}
	}
	body := []byte(`{"op":"add-learner","name":"replacement","peerUrl":"https://127.0.0.84:2380"}`)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/postgres/etcd-member", bytes.NewReader(body)))
	if recorder.Code != http.StatusConflict || recorder.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("response = %d %v: %s", recorder.Code, recorder.Header(), recorder.Body.String())
	}
	var diagnostic agentapi.ErrorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &diagnostic); err != nil || diagnostic.Error != "etcd returned HTTP 503: etcdserver: unhealthy cluster" {
		t.Fatalf("diagnostic = %+v, error = %v", diagnostic, err)
	}
	server := httptest.NewTLSServer(handler)
	defer server.Close()
	ca = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, err := agentapi.NewClient(agentapi.ClientOptions{BaseURL: server.URL, Token: "test-bearer", CAPEM: ca})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	err = client.Engine(ctx, pgspec.Engine, pgspec.ActionEtcdMember, pgspec.EtcdMemberRequest{Op: "add-learner", Name: "replacement", PeerURL: "https://127.0.0.84:2380"}, nil)
	var remote *agentapi.HTTPError
	if !errors.As(err, &remote) || remote.StatusCode != http.StatusConflict || remote.Message != diagnostic.Error {
		t.Fatalf("CP client did not surface action diagnostic: %#v (%v)", remote, err)
	}
}
