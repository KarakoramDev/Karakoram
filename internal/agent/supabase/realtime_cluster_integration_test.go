//go:build integration

// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent"
	"github.com/KarakoramDev/Karakoram/internal/agent/supabase/initsql"
	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbkeys"
	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
	"github.com/KarakoramDev/Karakoram/internal/pki"
	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"
)

// rcProc is one native process group started by the cluster harness.
type rcProc struct {
	cmd  *exec.Cmd
	done chan struct{}
	log  *os.File
	once sync.Once
}

func (p *rcProc) signal(sig syscall.Signal, grace time.Duration) {
	p.once.Do(func() {
		syscall.Kill(-p.cmd.Process.Pid, sig)
		select {
		case <-p.done:
		case <-time.After(grace):
			syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
			<-p.done
		}
		p.log.Close()
	})
}

// rcStart starts p in its own process group; owner keeps it alive across subtests.
func rcStart(t, owner *testing.T, ctx context.Context, logPath string, p agent.ProcessSpec) *rcProc {
	t.Helper()
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, p.Binary, p.Args...)
	cmd.Dir = p.Dir
	cmd.Env = append([]string{"PATH=/usr/local/bin:/usr/bin:/bin", "LANG=C.UTF-8"}, p.Env...)
	cmd.Stdout = f
	cmd.Stderr = f
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	// The harness owns group termination; context cancellation must not
	// kill only the group leader and leave the BEAM running.
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	if err := cmd.Start(); err != nil {
		f.Close()
		t.Fatalf("start %s: %v", logPath, err)
	}
	proc := &rcProc{cmd: cmd, done: make(chan struct{}), log: f}
	go func() { cmd.Wait(); close(proc.done) }()
	owner.Cleanup(func() { proc.signal(syscall.SIGTERM, 10*time.Second) })
	return proc
}

func rcSetEnv(p *agent.ProcessSpec, key, value string) {
	p.Env = slices.Clone(p.Env)
	for i, entry := range p.Env {
		if strings.HasPrefix(entry, key+"=") {
			p.Env[i] = key + "=" + value
			return
		}
	}
	p.Env = append(p.Env, key+"="+value)
}

// rcNode is one Realtime cluster member on its own loopback address.
type rcNode struct {
	name, address, dataDir string
	port                   int
	spec                   sbspec.Spec
	process                agent.ProcessSpec
	proc                   *rcProc
	runs                   int
	logs                   []string
}

func (n *rcNode) nodesFile() string {
	data, _ := os.ReadFile(filepath.Join(n.dataDir, "karakoram", realtimeNodesPath))
	return string(data)
}

func (n *rcNode) count() int { return readRealtimeNodes(n.dataDir, time.Now()) }

// rcHealthy mirrors healthy() for a member whose HTTP port is not 4000.
func rcHealthy(ctx context.Context, s sbspec.Spec, port int) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	token, err := sbkeys.LegacyJWT(s.RealtimeAdminSecret, "service_role", time.Now())
	if err != nil {
		return err
	}
	req, _ := http.NewRequestWithContext(ctx, "GET", fmt.Sprintf("http://127.0.0.1:%d/api/tenants/realtime-dev/health", port), nil)
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var health struct {
		Data struct {
			Healthy bool `json:"healthy"`
		} `json:"data"`
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&health); err != nil || !health.Data.Healthy {
		return errors.New("tenant not healthy")
	}
	return nil
}

// rcClient is a minimal Phoenix channel client over the raw Realtime socket.
type rcClient struct {
	ws     *websocket.Conn
	events chan []byte
	done   chan struct{}
	ref    int
	mu     sync.Mutex
}

func rcDial(t, owner *testing.T, ctx context.Context, port int, apikey string) *rcClient {
	t.Helper()
	address := fmt.Sprintf("ws://127.0.0.1:%d/socket/websocket?vsn=1.0.0&apikey=%s", port, url.QueryEscape(apikey))
	dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// Realtime resolves the tenant from the first Host label, as the gateway sets it.
	ws, _, err := websocket.Dial(dialCtx, address, &websocket.DialOptions{Host: "realtime-dev.supabase-realtime"})
	if err != nil {
		t.Fatalf("Realtime websocket upgrade on port %d failed: %v", port, err)
	}
	ws.SetReadLimit(1 << 20)
	c := &rcClient{ws: ws, events: make(chan []byte, 4096), done: make(chan struct{})}
	go func() {
		for {
			_, data, err := ws.Read(ctx)
			if err != nil {
				return
			}
			select {
			case c.events <- data:
			case <-c.done:
				return
			}
		}
	}()
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-c.done:
				return
			case <-ticker.C:
				c.send(ctx, "phoenix", "heartbeat", map[string]any{})
			}
		}
	}()
	owner.Cleanup(c.close)
	return c
}

func (c *rcClient) close() {
	select {
	case <-c.done:
	default:
		close(c.done)
		c.ws.CloseNow()
	}
}

func (c *rcClient) send(ctx context.Context, topic, event string, payload any) (string, error) {
	c.mu.Lock()
	c.ref++
	ref := strconv.Itoa(c.ref)
	c.mu.Unlock()
	data, err := json.Marshal(map[string]any{"topic": topic, "event": event, "ref": ref, "payload": payload})
	if err != nil {
		return "", err
	}
	wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return ref, c.ws.Write(wctx, websocket.MessageText, data)
}

// wait returns the first event accepted by match, or nil on timeout.
func (c *rcClient) wait(timeout time.Duration, match func(event map[string]any, raw []byte) bool) []byte {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case raw := <-c.events:
			var event map[string]any
			if json.Unmarshal(raw, &event) == nil && match(event, raw) {
				return raw
			}
		case <-timer.C:
			return nil
		}
	}
}

func (c *rcClient) join(t *testing.T, ctx context.Context, topic string, config map[string]any, token string) {
	t.Helper()
	ref, err := c.send(ctx, topic, "phx_join", map[string]any{"access_token": token, "config": config})
	if err != nil {
		t.Fatal(err)
	}
	reply := c.wait(20*time.Second, func(event map[string]any, _ []byte) bool {
		return event["event"] == "phx_reply" && event["ref"] == ref
	})
	if reply == nil {
		t.Fatalf("join %s: no reply", topic)
	}
	var event struct {
		Payload struct {
			Status string `json:"status"`
		} `json:"payload"`
	}
	if json.Unmarshal(reply, &event) != nil || event.Payload.Status != "ok" {
		t.Fatalf("join %s rejected: %s", topic, reply)
	}
}

func rcLeaf(t *testing.T, ca *pki.CA) (string, string) {
	t.Helper()
	cert, key, err := ca.Issue(pki.CertRequest{CommonName: "realtime", Server: true, Client: true})
	if err != nil {
		t.Fatal(err)
	}
	return string(cert), string(key)
}

func rcCookie(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

func rcTail(path string, lines int) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	all := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

// TestNativeRealtimeCluster runs three source-built Realtime members as a
// mutually authenticated TLS Erlang cluster on private loopback addresses and
// verifies cross-node fan-out, membership after loss/rejoin, and rejection of
// foreign-CA and wrong-cookie members.
func TestNativeRealtimeCluster(t *testing.T) {
	t.Run("ipv4", func(t *testing.T) { testNativeRealtimeCluster(t, false) })
	t.Run("ipv6", func(t *testing.T) {
		// The harness assigns fd00::11-15 to loopback in a private network namespace.
		l, err := net.Listen("tcp", "[fd00::11]:0")
		if err != nil {
			t.Skip("private IPv6 member addresses fd00::11-15 are not configured")
		}
		l.Close()
		testNativeRealtimeCluster(t, true)
	})
}

func testNativeRealtimeCluster(t *testing.T, ipv6 bool) {
	member := func(index int) string {
		if ipv6 {
			return fmt.Sprintf("fd00::%d", 10+index)
		}
		return fmt.Sprintf("127.0.0.%d", 10+index)
	}
	pg := os.Getenv("KARAKORAM_PG_BIN_DIR")
	realtimeDir := os.Getenv("KARAKORAM_SUPABASE_REALTIME_DIR")
	if pg == "" || realtimeDir == "" {
		t.Skip("native PostgreSQL and the source-built Realtime artifact are required")
	}
	// Processes and clients outlive the subtest that started them.
	top := t
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Minute)
	defer cancel()
	root := t.TempDir()
	if strings.ContainsFunc(root, func(r rune) bool { return r == ' ' }) {
		t.Fatalf("temporary directory %q contains spaces", root)
	}
	logDir := os.Getenv("KARAKORAM_SUPABASE_LOG_DIR")
	if logDir == "" {
		logDir = root
	}
	if err := os.MkdirAll(logDir, 0700); err != nil {
		t.Fatal(err)
	}
	startData, err := os.ReadFile(filepath.Join(realtimeDir, "app/releases/start_erl.data"))
	if err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(string(startData))
	if len(fields) != 2 {
		t.Fatal("unexpected Realtime release start data")
	}
	version := fields[1]

	init := exec.CommandContext(ctx, filepath.Join(pg, "initdb"), "-D", filepath.Join(root, "pgdata"), "-U", "postgres", "--auth-local=trust", "--auth-host=trust", "--no-locale", "--encoding=UTF8")
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v %s", err, output)
	}
	rcStart(t, t, ctx, filepath.Join(logDir, "realtime-cluster-postgres.log"), agent.ProcessSpec{Binary: filepath.Join(pg, "postgres"), Args: []string{"-D", filepath.Join(root, "pgdata"), "-h", "127.0.0.2", "-p", "5432", "-k", root, "-c", "wal_level=logical", "-c", "output_plugin_libraries=pgoutput,test_decoding,wal2json", "-c", "max_replication_slots=20", "-c", "max_wal_senders=20", "-c", "max_connections=300", "-c", "shared_buffers=64MB"}})
	var conn *pgx.Conn
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); {
		conn, err = pgx.Connect(ctx, "postgres://postgres@127.0.0.2:5432/postgres?sslmode=disable")
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		t.Fatal("PostgreSQL did not start")
	}
	defer conn.Close(context.Background())
	keys, err := sbkeys.Generate(rand.Reader, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	passwords := map[string]string{}
	for _, role := range []string{"supabase_admin", "supabase_auth_admin", "supabase_storage_admin", "authenticator"} {
		passwords[role] = "integration-" + rand.Text()
	}
	if err := initsql.Apply(ctx, conn, initsql.Plan([]string{"realtime"}, nil), passwords); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "CREATE TABLE public.native_realtime(id integer PRIMARY KEY, body text); ALTER PUBLICATION supabase_realtime ADD TABLE public.native_realtime; GRANT SELECT ON public.native_realtime TO anon, authenticated, service_role;"); err != nil {
		t.Fatal(err)
	}

	ca, err := pki.NewCA("karakoram-realtime-cluster", 0)
	if err != nil {
		t.Fatal(err)
	}
	foreignCA, err := pki.NewCA("karakoram-realtime-foreign", 0)
	if err != nil {
		t.Fatal(err)
	}
	cert, key := rcLeaf(t, ca)
	foreignCert, foreignKey := rcLeaf(t, foreignCA)
	cookie := rcCookie(t)
	cluster := &sbspec.RealtimeCluster{CAPEM: string(ca.CertPEM), CertPEM: cert, KeyPEM: key, Cookie: cookie}

	base := sbspec.Spec{RestartToken: "native-realtime-cluster", Component: "realtime", Version: version, InstallDir: realtimeDir, Topology: "single", DataPeers: []string{"127.0.0.2"}, Database: "postgres", DBRoles: passwords, SiteURL: "http://localhost:3000", APIExternalURL: "http://127.0.0.1:8000", GatewayURL: "http://127.0.0.1:8000", JWTSecret: keys.JWTSecret, AnonKey: keys.AnonKey, ServiceRoleKey: keys.ServiceRoleKey, SecretKeyBase: keys.SecretKeyBase, RealtimeDBEncKey: keys.RealtimeDBEncKey, VaultEncKey: keys.VaultEncKey, Upstreams: map[string]string{"realtime": "127.0.0.1:4000"}, RealtimeAdminSecret: rand.Text() + rand.Text(), RealtimeCluster: cluster}
	f, err := newForwarder(base, "127.0.0.1:5432")
	if err != nil {
		t.Fatal(err)
	}
	f.start(ctx)
	defer f.stop()

	var all []*rcNode
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for _, n := range all {
			t.Logf("=== %s realtime-nodes ===\n%s", n.name, n.nodesFile())
			for _, path := range n.logs {
				t.Logf("=== %s ===\n%s", path, rcTail(path, 80))
			}
		}
	})
	newNode := func(t *testing.T, index int, c *sbspec.RealtimeCluster) *rcNode {
		t.Helper()
		s := base
		s.RealtimeCluster = c
		s.DatabaseIPv6 = ipv6
		s = s.ProjectSecrets()
		// Spec.Validate requires the production /opt/karakoram layout; the
		// remaining fields, including the cluster identity, are validated as-is.
		check := s
		check.InstallDir = "/opt/karakoram/realtime-" + version
		if err := check.Validate(); err != nil {
			t.Fatal(err)
		}
		if err := validateService(s); err != nil {
			t.Fatal(err)
		}
		n := &rcNode{name: fmt.Sprintf("node%d", index), address: member(index), dataDir: filepath.Join(root, fmt.Sprintf("node%d", index)), port: 4010 + index, spec: s}
		p, files, err := Render(s, n.dataDir, n.address)
		if err != nil {
			t.Fatal(err)
		}
		// Realtime's HTTP listener binds every interface; members sharing one
		// network namespace need distinct ports. Everything else is per-address.
		rcSetEnv(&p, "PORT", strconv.Itoa(n.port))
		n.process = p
		for name, data := range files {
			path := filepath.Join(n.dataDir, "karakoram", name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		all = append(all, n)
		return n
	}
	writePeers := func(t *testing.T, n *rcNode, members []*rcNode) {
		t.Helper()
		names := make([]string, len(members))
		for i, m := range members {
			names[i] = "'realtime@" + m.address + "'"
		}
		data := "[" + strings.Join(names, ",") + "].\n"
		if err := os.WriteFile(filepath.Join(n.dataDir, "karakoram", realtimePeersPath), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	launch := func(t *testing.T, n *rcNode) {
		t.Helper()
		n.runs++
		path := filepath.Join(logDir, fmt.Sprintf("realtime-cluster-%s-run%d.log", n.name, n.runs))
		n.logs = append(n.logs, path)
		n.proc = rcStart(t, top, ctx, path, n.process)
	}
	waitHealthy := func(t *testing.T, timeout time.Duration, nodes ...*rcNode) {
		t.Helper()
		for _, n := range nodes {
			deadline := time.Now().Add(timeout)
			for rcHealthy(ctx, n.spec, n.port) != nil {
				select {
				case <-n.proc.done:
					t.Fatalf("%s exited before becoming healthy", n.name)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("%s did not become healthy", n.name)
				}
				time.Sleep(500 * time.Millisecond)
			}
		}
	}
	waitCount := func(t *testing.T, timeout time.Duration, want int, nodes ...*rcNode) time.Duration {
		t.Helper()
		began := time.Now()
		for {
			ok := true
			for _, n := range nodes {
				ok = ok && n.count() == want
			}
			if ok {
				return time.Since(began)
			}
			if time.Since(began) > timeout {
				for _, n := range nodes {
					t.Logf("%s observes %d: %q", n.name, n.count(), n.nodesFile())
				}
				t.Fatalf("members did not converge to %d nodes within %s", want, timeout)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	tenant := func(t *testing.T) []string {
		t.Helper()
		rows, err := conn.Query(ctx, "SELECT id::text FROM _realtime.tenants WHERE external_id = 'realtime-dev'")
		if err != nil {
			t.Fatal(err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}

	var n1, n2, n3 *rcNode
	var members []*rcNode
	if !t.Run("prepare", func(t *testing.T) {
		n1, n2, n3 = newNode(t, 1, cluster), newNode(t, 2, cluster), newNode(t, 3, cluster)
		members = []*rcNode{n1, n2, n3}
		began := time.Now()
		if err := Prepare(ctx, n1.spec, n1.process, n1.dataDir); err != nil {
			t.Fatal(err)
		}
		first := tenant(t)
		if len(first) != 1 {
			t.Fatalf("first seed produced %d realtime-dev tenants", len(first))
		}
		t.Logf("node1 migrate+seed took %s; tenant id %s", time.Since(began).Round(time.Millisecond), first[0])
		began = time.Now()
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i, n := range []*rcNode{n2, n3} {
			wg.Go(func() { errs[i] = Prepare(ctx, n.spec, n.process, n.dataDir) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
		after := tenant(t)
		if !slices.Equal(after, first) {
			t.Fatalf("concurrent re-seed changed the tenant: before %v after %v", first, after)
		}
		t.Logf("concurrent node2+node3 migrate+seed took %s; tenant unchanged", time.Since(began).Round(time.Millisecond))
	}) {
		t.FailNow()
	}

	if !t.Run("form", func(t *testing.T) {
		began := time.Now()
		for _, n := range members {
			writePeers(t, n, members)
			launch(t, n)
		}
		waitHealthy(t, 90*time.Second, members...)
		t.Logf("all members healthy after %s", time.Since(began).Round(time.Millisecond))
		waitCount(t, 90*time.Second, 3, members...)
		t.Logf("all members observe 3 nodes after %s", time.Since(began).Round(time.Millisecond))
		for _, n := range members {
			t.Logf("%s nodes: %q", n.name, n.nodesFile())
		}
	}) {
		t.FailNow()
	}

	const room = "realtime:cluster-room"
	var a, b *rcClient
	broadcast := func(t *testing.T, from, to *rcClient, label string) time.Duration {
		t.Helper()
		nonce := label + "-" + rand.Text()
		began := time.Now()
		// Resend until delivered: membership of a freshly (re)joined node
		// propagates asynchronously through the pubsub adapter.
		for range 20 {
			if _, err := from.send(ctx, room, "broadcast", map[string]any{"type": "broadcast", "event": "cluster", "payload": map[string]string{"nonce": nonce}}); err != nil {
				t.Fatal(err)
			}
			if to.wait(time.Second, func(event map[string]any, raw []byte) bool {
				return event["event"] == "broadcast" && bytes.Contains(raw, []byte(nonce))
			}) != nil {
				return time.Since(began)
			}
		}
		t.Fatalf("broadcast %s was not delivered across nodes", label)
		return 0
	}
	if !t.Run("cross-node", func(t *testing.T) {
		config := func(key string) map[string]any {
			return map[string]any{"broadcast": map[string]any{"self": false, "ack": false}, "presence": map[string]any{"key": key, "enabled": true}}
		}
		a = rcDial(t, top, ctx, n1.port, keys.AnonKey)
		b = rcDial(t, top, ctx, n3.port, keys.AnonKey)
		a.join(t, ctx, room, config("client-a"), keys.AnonKey)
		b.join(t, ctx, room, config("client-b"), keys.AnonKey)
		t.Logf("node1 -> node3 broadcast delivered in %s", broadcast(t, a, b, "a-to-b").Round(time.Millisecond))
		if _, err := b.send(ctx, room, "presence", map[string]any{"type": "presence", "event": "track", "payload": map[string]string{"who": "client-b"}}); err != nil {
			t.Fatal(err)
		}
		if a.wait(20*time.Second, func(event map[string]any, _ []byte) bool {
			payload, _ := event["payload"].(map[string]any)
			switch event["event"] {
			case "presence_diff":
				joins, _ := payload["joins"].(map[string]any)
				_, ok := joins["client-b"]
				return ok
			case "presence_state":
				_, ok := payload["client-b"]
				return ok
			}
			return false
		}) == nil {
			t.Fatal("node1 client did not observe node3 presence")
		}
		t.Log("node3 presence observed on node1")

		c := rcDial(t, t, ctx, n2.port, keys.ServiceRoleKey)
		defer c.close()
		topic := "realtime:public:native_realtime"
		ref, err := c.send(ctx, topic, "phx_join", map[string]any{"access_token": keys.ServiceRoleKey, "config": map[string]any{"broadcast": map[string]any{"self": false}, "presence": map[string]any{"key": "client-c"}, "postgres_changes": []map[string]string{{"event": "INSERT", "schema": "public", "table": "native_realtime"}}}})
		if err != nil {
			t.Fatal(err)
		}
		joined, subscribed := false, false
		deadline := time.Now().Add(60 * time.Second)
		for (!joined || !subscribed) && time.Now().Before(deadline) {
			c.wait(time.Until(deadline), func(event map[string]any, raw []byte) bool {
				payload, _ := event["payload"].(map[string]any)
				switch {
				case event["event"] == "phx_reply" && event["ref"] == ref:
					if payload["status"] != "ok" {
						t.Fatalf("postgres_changes join rejected: %s", raw)
					}
					joined = true
					return true
				case event["event"] == "system" && payload["extension"] == "postgres_changes":
					if payload["status"] != "ok" {
						t.Fatalf("postgres_changes subscription rejected: %s", raw)
					}
					subscribed = true
					return true
				}
				return false
			})
		}
		if !joined || !subscribed {
			t.Fatalf("postgres_changes subscription on node2 not ready (joined=%v subscribed=%v)", joined, subscribed)
		}
		if _, err := conn.Exec(ctx, "INSERT INTO public.native_realtime VALUES(1,'cluster-insert')"); err != nil {
			t.Fatal(err)
		}
		if c.wait(30*time.Second, func(event map[string]any, raw []byte) bool {
			return event["event"] == "postgres_changes" && bytes.Contains(raw, []byte("cluster-insert"))
		}) == nil {
			t.Fatal("node2 subscriber did not receive the PostgreSQL INSERT")
		}
		t.Log("PostgreSQL INSERT delivered to node2 subscriber")
	}) {
		t.FailNow()
	}

	if !t.Run("loss-rejoin", func(t *testing.T) {
		n2.proc.signal(syscall.SIGKILL, 10*time.Second)
		took := waitCount(t, 30*time.Second, 2, n1, n3)
		t.Logf("node1/node3 observe 2 nodes %s after SIGKILL of node2: %q", took.Round(time.Millisecond), n1.nodesFile())
		t.Logf("node1 -> node3 broadcast after loss delivered in %s", broadcast(t, a, b, "after-loss").Round(time.Millisecond))
		began := time.Now()
		launch(t, n2)
		waitHealthy(t, 90*time.Second, n2)
		waitCount(t, 90*time.Second, 3, members...)
		t.Logf("node2 rejoined; all members observe 3 nodes after %s", time.Since(began).Round(time.Millisecond))
		t.Logf("node3 -> node1 broadcast after rejoin delivered in %s", broadcast(t, b, a, "after-rejoin").Round(time.Millisecond))
	}) {
		t.FailNow()
	}

	t.Run("reject-untrusted", func(t *testing.T) {
		foreign := newNode(t, 4, &sbspec.RealtimeCluster{CAPEM: string(foreignCA.CertPEM), CertPEM: foreignCert, KeyPEM: foreignKey, Cookie: cookie})
		wrongCookie := newNode(t, 5, &sbspec.RealtimeCluster{CAPEM: string(ca.CertPEM), CertPEM: cert, KeyPEM: key, Cookie: rcCookie(t)})
		outsiders := []*rcNode{foreign, wrongCookie}
		for _, n := range outsiders {
			writePeers(t, n, members)
			launch(t, n)
		}
		// Each outsider's keeper must be running (it reports at least itself)
		// before absence of membership is meaningful.
		for deadline := time.Now().Add(90 * time.Second); foreign.count() == 0 || wrongCookie.count() == 0; {
			for _, n := range outsiders {
				select {
				case <-n.proc.done:
					t.Fatalf("%s exited", n.name)
				default:
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("outsider keepers did not report")
			}
			time.Sleep(500 * time.Millisecond)
		}
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(time.Second) {
			for _, n := range members {
				nodes := n.nodesFile()
				if n.count() != 3 || strings.Contains(nodes, "@"+member(4)+"\n") || strings.Contains(nodes, "@"+member(5)+"\n") {
					t.Fatalf("%s membership changed: %q", n.name, nodes)
				}
			}
			for _, n := range outsiders {
				if got := n.count(); got != 1 || strings.TrimSpace(strings.SplitN(n.nodesFile(), "\n", 2)[1]) != "realtime@"+n.address {
					t.Fatalf("%s joined the cluster: %q", n.name, n.nodesFile())
				}
			}
		}
		t.Log("foreign-CA and wrong-cookie members stayed isolated for 20s; members remained at 3")

		if c, err := net.DialTimeout("tcp", net.JoinHostPort(member(1), "4369"), 2*time.Second); err == nil {
			c.Close()
			t.Fatal("EPMD port 4369 is listening on the member address")
		}
		for _, port := range []int{sbspec.RealtimeDistributionPort, sbspec.RealtimeRPCPort} {
			for _, other := range []string{"127.0.0.1", "::1"} {
				if c, err := net.DialTimeout("tcp", net.JoinHostPort(other, strconv.Itoa(port)), 2*time.Second); err == nil {
					c.Close()
					t.Fatalf("inter-member port %d is reachable beyond the member address on %s", port, other)
				}
			}
			address := net.JoinHostPort(member(1), strconv.Itoa(port))
			c, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", address, &tls.Config{InsecureSkipVerify: true})
			if err != nil {
				t.Logf("%s rejected certificate-less TLS at handshake: %v", address, err)
				continue
			}
			// TLS 1.3 servers reject a missing client certificate after the
			// client's handshake completes; the alert surfaces on first read.
			c.SetDeadline(time.Now().Add(5 * time.Second))
			_, err = c.Read(make([]byte, 1))
			c.Close()
			var timeout net.Error
			if err == nil || (errors.As(err, &timeout) && timeout.Timeout()) {
				t.Fatalf("%s accepted a TLS client without a certificate", address)
			}
			t.Logf("%s rejected certificate-less TLS: %v", address, err)
		}
	})
}
