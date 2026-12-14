// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors
package supabase

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/KarakoramDev/Karakoram/internal/engine/supabase/sbspec"
)

const (
	realtimePeersPath    = "supabase/realtime-peers.eterm"
	realtimeNodesPath    = "supabase/realtime-nodes"
	realtimePeerInterval = 5 * time.Second
)

func renderRealtimeCluster(cluster *sbspec.RealtimeCluster, dir, address string, env map[string]string, files map[string][]byte) error {
	ip := net.ParseIP(address)
	if ip == nil {
		return errors.New("the Realtime cluster requires a member IP literal")
	}
	if strings.ContainsAny(dir, "\"'\x00") || strings.ContainsFunc(dir, unicode.IsSpace) {
		return errors.New("the Realtime cluster data path cannot contain whitespace, quotes, or NUL")
	}
	protocol := "inet_tls"
	var parts []string
	if v4 := ip.To4(); v4 != nil {
		parts = make([]string, len(v4))
		for i, octet := range v4 {
			parts[i] = strconv.Itoa(int(octet))
		}
	} else {
		protocol = "inet6_tls"
		parts = make([]string, net.IPv6len/2)
		for i := range parts {
			parts[i] = strconv.Itoa(int(binary.BigEndian.Uint16(ip[2*i:])))
		}
	}
	const (
		caPath     = "supabase/realtime-ca.pem"
		certPath   = "supabase/realtime-cert.pem"
		keyPath    = "supabase/realtime-key.pem"
		distPath   = "supabase/realtime-dist.conf"
		keeperPath = "supabase/realtime-keeper.script"
	)
	ca, cert, key := filepath.Join(dir, caPath), filepath.Join(dir, certPath), filepath.Join(dir, keyPath)
	files[caPath] = []byte(cluster.CAPEM)
	files[certPath] = []byte(cluster.CertPEM)
	files[keyPath] = []byte(cluster.KeyPEM)
	common := fmt.Sprintf("{certfile,%s},{keyfile,%s},{cacertfile,%s},{verify,verify_peer}", erlangString(cert), erlangString(key), erlangString(ca))
	files[distPath] = fmt.Appendf(nil, `[{server,[%s,{fail_if_no_peer_cert,true},{versions,['tlsv1.3']}]},{client,[%s,{server_name_indication,disable},{versions,['tlsv1.3']}]}].`+"\n", common, common)
	nodes := filepath.Join(dir, realtimeNodesPath)
	files[keeperPath] = fmt.Appendf(nil, realtimeKeeper, erlangString(filepath.Join(dir, realtimePeersPath)), erlangString(nodes+".tmp"), erlangString(nodes), realtimePeerInterval.Milliseconds())
	env["POD_IP"] = ip.String()
	env["RELEASE_COOKIE"] = cluster.Cookie
	env["ERL_AFLAGS"] = fmt.Sprintf("-proto_dist %s +S 2:2 +SDcpu 1 +SDio 1 -ssl_dist_optfile %s -start_epmd false -erl_epmd_port %d -kernel inet_dist_use_interface {%s} -s file script %s",
		protocol, filepath.Join(dir, distPath), sbspec.RealtimeDistributionPort, strings.Join(parts, ","), filepath.Join(dir, keeperPath))
	// gen_rpc runs only over mutually authenticated TLS.
	port := strconv.Itoa(sbspec.RealtimeRPCPort)
	env["GEN_RPC_SSL_SERVER_PORT"], env["GEN_RPC_SSL_CLIENT_PORT"] = port, port
	env["GEN_RPC_SOCKET_IP"] = env["POD_IP"]
	if protocol == "inet6_tls" {
		// gen_rpc dials peers by the address in their node names and adds inet6
		// to its socket options only in this mode.
		env["GEN_RPC_IPV6_ONLY"] = "true"
	}
	env["GEN_RPC_CERTFILE"], env["GEN_RPC_KEYFILE"], env["GEN_RPC_CACERTFILE"] = cert, key, ca
	return nil
}

func erlangString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			b.WriteByte('\\')
			b.WriteRune(r)
		case !unicode.IsPrint(r):
			fmt.Fprintf(&b, `\x{%x}`, r)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// Release evals (migrate/seed) are not distributed. In the serving VM each
// connect runs separately so an unreachable peer never delays the observation.
const realtimeKeeper = `case is_alive() of
  false -> ok;
  true ->
    PeersFile = %s,
    TempFile = %s,
    NodesFile = %s,
    spawn(fun() ->
      Keep = fun Keep() ->
        Connected = nodes(),
        case file:consult(PeersFile) of
          {ok, [Peers]} when is_list(Peers) ->
            [spawn(fun() -> net_kernel:connect_node(N) end) || N <- Peers, is_atom(N), N =/= node(), not lists:member(N, Connected)];
          _ -> ok
        end,
        Observation = [integer_to_list(erlang:system_time(second)), "\n" | [[atom_to_list(N), "\n"] || N <- [node() | nodes()]]],
        case file:write_file(TempFile, Observation) of
          ok ->
            case file:change_mode(TempFile, 8#600) of
              ok -> file:rename(TempFile, NodesFile);
              _ -> ok
            end;
          _ -> ok
        end,
        timer:sleep(%d),
        Keep()
      end,
      Keep()
    end),
    ok
end.
`

func realtimeMemberAddress(ctx context.Context, s sbspec.Spec, dial func(context.Context, string, string) (net.Conn, error)) (string, error) {
	if len(s.DataPeers) == 0 {
		return "", errors.New("the Realtime cluster requires a database peer")
	}
	network := "udp4"
	if s.DatabaseIPv6 {
		network = "udp6"
	}
	// UDP connect selects a local route without sending any traffic.
	conn, err := dial(ctx, network, net.JoinHostPort(s.DataPeers[0], "5432"))
	if err != nil {
		return "", errors.New("discover Realtime member route failed")
	}
	defer conn.Close()
	address, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || !realtimePeerIP(address.IP, s.DatabaseIPv6) {
		return "", errors.New("the Realtime database route has no usable local address in the configured family")
	}
	return address.IP.String(), nil
}

func realtimePeerIP(ip net.IP, ipv6 bool) bool {
	return ip.IsGlobalUnicast() && (ip.To4() == nil) == ipv6
}

type realtimePeers struct {
	upstream string
	ipv6     bool
	lookup   func(context.Context, string, string) ([]net.IP, error)
	write    func(string, []byte, os.FileMode) error
	last     string
}

func (p *realtimePeers) refresh(ctx context.Context) error {
	host, _, err := net.SplitHostPort(p.upstream)
	if err != nil || host == "" {
		return errors.New("discovery of Realtime peers requires a host:port upstream")
	}
	family := "ip4"
	if p.ipv6 {
		family = "ip6"
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	ips, err := p.lookup(ctx, family, host)
	if err != nil {
		return err
	}
	peers := make([]string, 0, len(ips))
	for _, ip := range ips {
		if realtimePeerIP(ip, p.ipv6) {
			peers = append(peers, "'realtime@"+ip.String()+"'")
		}
	}
	slices.Sort(peers)
	data := "[" + strings.Join(slices.Compact(peers), ",") + "].\n"
	if data == p.last {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.write(realtimePeersPath, []byte(data), 0600); err != nil {
		return err
	}
	p.last = data
	return nil
}

func (p *realtimePeers) start() func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(realtimePeerInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				// A failed resolution must not erase the last known peers.
				_ = p.refresh(ctx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func readRealtimeNodes(dataDir string, now time.Time) int {
	data, err := os.ReadFile(filepath.Join(dataDir, "karakoram", realtimeNodesPath))
	if err != nil {
		return 0
	}
	timestamp, names, _ := strings.Cut(string(data), "\n")
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || seconds < now.Unix()-20 || seconds > now.Unix()+5 {
		return 0
	}
	count := 0
	for line := range strings.SplitSeq(names, "\n") {
		if line != "" {
			count++
		}
	}
	return count
}

func realtimeSeedFingerprint(s sbspec.Spec, env []string) string {
	// A release version change re-runs its seed once, as every start did before.
	fields := [...]string{"karakoram/realtime-seed/v1", s.JWTSecret, s.JWKS, "", "", "", "", "", "", s.Version, s.RealtimeDBEncKey}
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		switch name {
		case "DB_HOST":
			fields[3] = value
		case "DB_PORT":
			fields[4] = value
		case "DB_USER":
			fields[5] = value
		case "DB_PASSWORD":
			fields[6] = value
		case "DB_NAME":
			fields[7] = value
		case "DB_SSL":
			fields[8] = value
		}
	}
	sum := sha256.Sum256([]byte(strings.Join(fields[:], "\x00")))
	return hex.EncodeToString(sum[:])
}
