// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
)

func TestRenderRealtimeCluster(t *testing.T) {
	s := testSpec("realtime")
	s.RealtimeCluster = &sbspec.RealtimeCluster{CAPEM: "test-ca", CertPEM: "test-cert", KeyPEM: "test-key", Cookie: strings.Repeat("a", 64)}
	for _, tc := range []struct {
		address, protocol, tuple string
		ipv6                     bool
	}{
		{"10.20.30.40", "inet_tls", "{10,20,30,40}", false},
		{"fd00:ab::cdef", "inet6_tls", "{64768,171,0,0,0,0,0,52719}", true},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			s.DatabaseIPv6 = tc.ipv6
			dir := t.TempDir()
			prefix := filepath.Join(dir, "karakoram", "supabase")
			p, files, err := Render(s, dir, tc.address)
			if err != nil {
				t.Fatal(err)
			}
			var diagnostics map[string]string
			if err := json.Unmarshal(files["supabase/environment.json"], &diagnostics); err != nil {
				t.Fatal(err)
			}
			expected := map[string]string{
				"APP_NAME":                "realtime",
				"POD_IP":                  tc.address,
				"CLUSTER_STRATEGIES":      "",
				"RELEASE_COOKIE":          s.RealtimeCluster.Cookie,
				"GEN_RPC_SSL_SERVER_PORT": "5369",
				"GEN_RPC_SSL_CLIENT_PORT": "5369",
				"GEN_RPC_SOCKET_IP":       tc.address,
				"GEN_RPC_CERTFILE":        filepath.Join(prefix, "realtime-cert.pem"),
				"GEN_RPC_KEYFILE":         filepath.Join(prefix, "realtime-key.pem"),
				"GEN_RPC_CACERTFILE":      filepath.Join(prefix, "realtime-ca.pem"),
				"ERL_AFLAGS": fmt.Sprintf("-proto_dist %s +S 2:2 +SDcpu 1 +SDio 1 -ssl_dist_optfile %s -start_epmd false -erl_epmd_port 4370 -kernel inet_dist_use_interface %s -s file script %s",
					tc.protocol, filepath.Join(prefix, "realtime-dist.conf"), tc.tuple, filepath.Join(prefix, "realtime-keeper.script")),
			}
			// gen_rpc dials IPv6 peers only with its IPv6 socket mode.
			if tc.ipv6 {
				expected["GEN_RPC_IPV6_ONLY"] = "true"
			} else if slices.ContainsFunc(p.Env, func(e string) bool { return strings.HasPrefix(e, "GEN_RPC_IPV6_ONLY=") }) {
				t.Error("IPv4 members must keep gen_rpc in IPv4 socket mode")
			}
			for k, v := range expected {
				if !slices.Contains(p.Env, k+"="+v) {
					t.Errorf("unexpected process environment for %s", k)
				}
				if k != "RELEASE_COOKIE" {
					if got, ok := diagnostics[k]; !ok || got != v {
						t.Errorf("diagnostic environment missing rendered %s", k)
					}
				}
			}
			for _, entry := range p.Env {
				if strings.HasPrefix(entry, "GEN_RPC_TCP_") || strings.HasPrefix(entry, "ERL_EPMD_ADDRESS=") || strings.Contains(entry, s.RealtimeCluster.KeyPEM) && !strings.HasPrefix(entry, "GEN_RPC_KEYFILE=") {
					t.Errorf("unexpected cluster environment: %s", entry)
				}
			}
			if _, present := diagnostics["RELEASE_COOKIE"]; present {
				t.Error("cookie must not be written to diagnostic environment")
			}
			for path, pem := range map[string]string{"realtime-ca.pem": s.RealtimeCluster.CAPEM, "realtime-cert.pem": s.RealtimeCluster.CertPEM, "realtime-key.pem": s.RealtimeCluster.KeyPEM} {
				if string(files["supabase/"+path]) != pem {
					t.Errorf("missing transport identity file %s", path)
				}
			}
			dist := string(files["supabase/realtime-dist.conf"])
			if strings.Count(dist, "{verify,verify_peer}") != 2 || strings.Count(dist, "{versions,['tlsv1.3']}") != 2 {
				t.Error("both distribution directions must use verified TLS 1.3")
			}
			for _, option := range []string{"{fail_if_no_peer_cert,true}", "{server_name_indication,disable}", erlangString(expected["GEN_RPC_CERTFILE"]), erlangString(expected["GEN_RPC_KEYFILE"]), erlangString(expected["GEN_RPC_CACERTFILE"])} {
				if !strings.Contains(dist, option) {
					t.Errorf("distribution config missing %s", option)
				}
			}
			keeper := string(files["supabase/realtime-keeper.script"])
			for _, option := range []string{"case is_alive()", erlangString(filepath.Join(prefix, "realtime-peers.eterm")), erlangString(filepath.Join(prefix, "realtime-nodes.tmp")), erlangString(filepath.Join(prefix, "realtime-nodes")), "net_kernel:connect_node", "file:rename", "8#600", "timer:sleep(5000)"} {
				if !strings.Contains(keeper, option) {
					t.Errorf("keeper script missing %s", option)
				}
			}
		})
	}
	for _, tc := range []struct{ dir, address string }{
		{"/safe", ""},
		{"/safe", "realtime.internal"},
		{"/unsafe path", "10.20.30.40"},
		{`/unsafe"path`, "10.20.30.40"},
		{`/unsafe'path`, "10.20.30.40"},
	} {
		if _, _, err := Render(s, tc.dir, tc.address); err == nil {
			t.Errorf("accepted directory %q and address %q", tc.dir, tc.address)
		}
	}
}

func TestRealtimePeerDiscovery(t *testing.T) {
	var ips []net.IP
	var lookupErr error
	var writes int
	var file string
	p := realtimePeers{
		upstream: "cluster-rt.internal:4000",
		lookup: func(_ context.Context, family, host string) ([]net.IP, error) {
			if want := "ip4"; family != want || host != "cluster-rt.internal" {
				t.Errorf("lookup(%q, %q), expected (%q, cluster-rt.internal)", family, host, want)
			}
			return ips, lookupErr
		},
		write: func(name string, data []byte, mode os.FileMode) error {
			if name != "supabase/realtime-peers.eterm" || mode != 0600 {
				t.Errorf("unexpected write to %s mode %o", name, mode)
			}
			writes++
			file = string(data)
			return nil
		},
	}
	ips = []net.IP{
		net.ParseIP("10.0.0.8"), net.ParseIP("10.0.0.2"), net.ParseIP("10.0.0.2"),
		net.ParseIP("127.0.0.1"), net.ParseIP("0.0.0.0"), net.ParseIP("169.254.1.1"), net.ParseIP("224.0.0.1"), net.ParseIP("fd00::1"),
	}
	if err := p.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	const want = "['realtime@10.0.0.2','realtime@10.0.0.8'].\n"
	if writes != 1 || file != want {
		t.Fatalf("got %d writes and %q, want one write of %q", writes, file, want)
	}
	slices.Reverse(ips)
	if err := p.refresh(t.Context()); err != nil || writes != 1 {
		t.Fatalf("unchanged set rewrote peers: %d writes, %v", writes, err)
	}
	lookupErr = errors.New("temporary resolution failure")
	if err := p.refresh(t.Context()); !errors.Is(err, lookupErr) || file != want || writes != 1 {
		t.Fatalf("lookup failure did not preserve peers: %q, %d writes, %v", file, writes, err)
	}
	p.ipv6 = true
	p.upstream = "[fd00::1]:4000"
	p.lookup = func(_ context.Context, family, host string) ([]net.IP, error) {
		if family != "ip6" || host != "fd00::1" {
			t.Errorf("IPv6 lookup got (%q, %q)", family, host)
		}
		return []net.IP{net.ParseIP("10.0.0.2"), net.ParseIP("::1"), net.ParseIP("fe80::a"), net.ParseIP("fd00::1")}, nil
	}
	if err := p.refresh(t.Context()); err != nil || file != "['realtime@fd00::1'].\n" || writes != 2 {
		t.Fatalf("changed IPv6 set not recorded: %q, %d writes, %v", file, writes, err)
	}
}

func TestReadRealtimeNodes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "karakoram", realtimeNodesPath)
	now := time.Unix(1000, 0)
	if got := readRealtimeNodes(dir, now); got != 0 {
		t.Fatalf("missing observation reported %d nodes", got)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, data string
		want       int
	}{
		{"fresh", "1000\nrealtime@10.0.0.1\nrealtime@10.0.0.2\n", 2},
		{"stale", "979\nrealtime@10.0.0.1\n", 0},
		{"future", "1006\nrealtime@10.0.0.1\n", 0},
		{"slight clock skew", "1005\nrealtime@10.0.0.1\n", 1},
		{"bad timestamp", "invalid\nrealtime@10.0.0.1\n", 0},
		{"empty observation", "1000\n", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			if got := readRealtimeNodes(dir, now); got != tc.want {
				t.Fatalf("observed %d nodes, want %d", got, tc.want)
			}
		})
	}
}

func TestRealtimeMemberAddress(t *testing.T) {
	for _, tc := range []struct {
		ip, network string
		ipv6, ok    bool
	}{
		{"10.0.0.10", "udp4", false, true},
		{"fd00::2", "udp6", true, true},
		{"127.0.0.1", "udp4", false, false},
		{"fe80::1", "udp6", true, false},
		{"10.0.0.10", "udp6", true, false},
	} {
		t.Run(tc.network+"/"+tc.ip, func(t *testing.T) {
			s := testSpec("realtime")
			s.DataPeers = []string{"db.internal", "db2.internal"}
			s.DatabaseIPv6 = tc.ipv6
			ip, err := realtimeMemberAddress(t.Context(), s, func(_ context.Context, network, endpoint string) (net.Conn, error) {
				if network != tc.network || endpoint != "db.internal:5432" {
					t.Errorf("dial(%q, %q), want (%q, db.internal:5432)", network, endpoint, tc.network)
				}
				return testRealtimeRoute{local: &net.UDPAddr{IP: net.ParseIP(tc.ip)}}, nil
			})
			if tc.ok && (err != nil || ip != tc.ip) || !tc.ok && (err == nil || ip != "") {
				t.Errorf("unexpected local route: %q, %v", ip, err)
			}
		})
	}
}

type testRealtimeRoute struct {
	net.Conn
	local net.Addr
}

func (r testRealtimeRoute) LocalAddr() net.Addr { return r.local }
func (testRealtimeRoute) Close() error          { return nil }

func TestRealtimeSeedFingerprint(t *testing.T) {
	s := sbspec.Spec{JWTSecret: strings.Repeat("a", 32), JWKS: `{"keys":[]}`}
	env := []string{"DB_HOST=127.0.0.1", "DB_PORT=5432", "DB_USER=supabase_admin", "DB_PASSWORD=one", "DB_NAME=postgres", "DB_SSL=true", "PORT=4000"}
	base := realtimeSeedFingerprint(s, env)
	if len(base) != 64 || base != realtimeSeedFingerprint(s, append([]string{"UNRELATED=1"}, env...)) {
		t.Fatalf("fingerprint must be a stable digest of seed inputs only: %q", base)
	}
	rotated := s
	rotated.JWTSecret = strings.Repeat("b", 32)
	if realtimeSeedFingerprint(rotated, env) == base {
		t.Fatal("tenant JWT secret rotation must re-seed")
	}
	upgraded := s
	upgraded.Version = "2.158.2"
	if realtimeSeedFingerprint(upgraded, env) == base {
		t.Fatal("a Realtime release change must re-run its seed")
	}
	changed := slices.Clone(env)
	changed[3] = "DB_PASSWORD=two"
	if realtimeSeedFingerprint(s, changed) == base {
		t.Fatal("tenant database credential change must re-seed")
	}
}
