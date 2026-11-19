// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

//go:build native

package postgres

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/engine/postgres/pgspec"
)

// Exercise strict-reconfig-check (left at its default) with real mutual TLS,
// production process arguments, and the agent's membership gateway client.
func TestNativeEtcdLostVoterReplacement(t *testing.T) {
	binary := os.Getenv("KARAKORAM_CITUS_ETCD")
	if binary == "" {
		t.Skip("set KARAKORAM_CITUS_ETCD to run native etcd acceptance")
	}
	if _, err := os.Stat(binary); err != nil {
		t.Fatal(err)
	}
	ca, cert := nativeEtcdTLS(t)
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var specs [3]pgspec.Spec
	var commands [3]*exec.Cmd
	var exits [3]chan error
	initial := "member0=https://127.0.0.81:2380,member1=https://127.0.0.82:2380,member2=https://127.0.0.83:2380"
	start := func(s pgspec.Spec) (*exec.Cmd, chan error) {
		t.Helper()
		p := dataPaths(filepath.Join(root, s.Member))
		for _, dir := range []string{p.root, p.etcd} {
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		for name, content := range map[string]string{"ca.pem": ca, "server.pem": cert.CertPEM, "server.key": cert.KeyPEM} {
			if err := os.WriteFile(filepath.Join(p.root, name), []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
		}
		log, err := os.Create(filepath.Join(p.root, "etcd.log"))
		if err != nil {
			t.Fatal(err)
		}
		process := etcdProcess(s, p)
		cmd := exec.CommandContext(ctx, binary, process.Args...)
		cmd.Dir, cmd.Stdout, cmd.Stderr = process.Dir, log, log
		if err := cmd.Start(); err != nil {
			_ = log.Close()
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("etcd did not exit")
			}
			_ = log.Close()
			if t.Failed() {
				data, _ := os.ReadFile(log.Name())
				t.Logf("%s diagnostics:\n%s", s.Member, data)
			}
		})
		return cmd, done
	}
	for i := range specs {
		s := testSpec()
		s.Member = fmt.Sprintf("member%d", i)
		s.ListenHost = fmt.Sprintf("127.0.0.%d", 81+i)
		s.Peers = []pgspec.Peer{{Name: s.Member, Host: s.ListenHost, Etcd: "voter"}}
		s.CAPEM, s.ServerCert = ca, cert
		s.Etcd = &pgspec.Etcd{InitialCluster: initial, State: "new", Token: filepath.Base(root)}
		specs[i] = s
		commands[i], exits[i] = start(s)
	}
	waitQuorum := func(s pgspec.Spec) {
		t.Helper()
		var err error
		for ctx.Err() == nil {
			probeCtx, stop := context.WithTimeout(ctx, time.Second)
			err = etcdRequest(probeCtx, s, "/v3/kv/range", map[string]any{"key": "a2s="}, nil)
			stop()
			if err == nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("quorum unavailable: %v", err)
	}
	for _, s := range specs {
		waitQuorum(s)
	}
	// etcd's membership health check requires peers connected for five seconds.
	time.Sleep(6 * time.Second)
	members, err := etcdMembers(ctx, specs[0], pgspec.EtcdMemberRequest{Op: "list"})
	if err != nil || len(members.Members) != 3 {
		t.Fatalf("initial membership: %+v, %v", members, err)
	}
	deadID := ""
	for _, member := range members.Members {
		if member.Name == specs[2].Member {
			deadID = member.ID
		}
		if member.Learner {
			t.Fatal("initial member is not a voter")
		}
	}
	if deadID == "" {
		t.Fatal("dead voter ID missing")
	}
	if err := commands[2].Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exits[2]:
		exits[2] <- err
	case <-ctx.Done():
		t.Fatal("dead voter did not exit")
	}
	waitQuorum(specs[0])
	// Allow peer transport to observe process loss before testing strict checks.
	time.Sleep(6 * time.Second)
	request := pgspec.EtcdMemberRequest{Op: "add-learner", Name: "replacement", PeerURL: "https://127.0.0.84:2380"}
	_, err = etcdMembers(ctx, specs[0], request)
	if err == nil || !strings.Contains(err.Error(), "unhealthy cluster") {
		t.Fatalf("add before eviction = %v, want surfaced unhealthy cluster", err)
	}
	t.Logf("add before eviction rejected: %v", err)
	members, err = etcdMembers(ctx, specs[0], pgspec.EtcdMemberRequest{Op: "remove", MemberID: deadID})
	if err != nil || len(members.Members) != 2 {
		t.Fatalf("remove dead voter: %+v, %v", members, err)
	}
	for _, s := range specs[:2] {
		waitQuorum(s)
	}
	// Reuse the now-free predecessor address with fresh storage and identity.
	request.PeerURL = "https://127.0.0.83:2380"
	members, err = etcdMembers(ctx, specs[0], request)
	if err != nil || len(members.Members) != 3 {
		t.Fatalf("add after eviction: %+v, %v", members, err)
	}
	learners := 0
	for _, member := range members.Members {
		if member.Learner {
			learners++
			if member.Name != request.Name {
				t.Fatalf("unexpected learner: %+v", member)
			}
		}
	}
	if learners != 1 {
		t.Fatalf("learner count = %d, want 1", learners)
	}
	t.Log("dead voter removed, both survivors retain quorum, replacement learner added")
	replacement := specs[2]
	replacement.Member = request.Name
	replacement.Peers = []pgspec.Peer{{Name: replacement.Member, Host: replacement.ListenHost, Etcd: "learner"}}
	replacement.Etcd = &pgspec.Etcd{InitialCluster: members.InitialCluster, State: "existing", Token: specs[0].Etcd.Token}
	if strings.Contains(replacement.Etcd.InitialCluster, "member2=") {
		t.Fatalf("join cluster retained removed predecessor: %s", replacement.Etcd.InitialCluster)
	}
	start(replacement)
	// Learners cannot serve linearizable reads. Promotion is accepted only once
	// etcd confirms that the new member has caught up.
	learnerID := ""
	for _, member := range members.Members {
		if member.Learner {
			learnerID = member.ID
		}
	}
	for ctx.Err() == nil {
		members, err = etcdMembers(ctx, specs[0], pgspec.EtcdMemberRequest{Op: "promote", MemberID: learnerID})
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || len(members.Members) != 3 {
		t.Fatalf("promote replacement: %+v, %v", members, err)
	}
	for _, member := range members.Members {
		if member.Learner || member.ID == deadID {
			t.Fatalf("unexpected voter configuration after promotion: %+v", member)
		}
	}
	for _, s := range []pgspec.Spec{specs[0], specs[1], replacement} {
		waitQuorum(s)
	}
	t.Log("replacement joined with post-removal initial cluster, synchronized, and promoted; all three voters serve linearizable reads")
}

func nativeEtcdTLS(t *testing.T) (string, *pgspec.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "native-etcd-ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	// Outgoing loopback sockets use 127.0.0.1 even when the listener has a
	// different loopback address. etcd verifies the peer client's source IP.
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "native-etcd"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("127.0.0.81"), net.ParseIP("127.0.0.82"), net.ParseIP("127.0.0.83")}}
	der, err = x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(caPEM), &pgspec.Certificate{CertPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), KeyPEM: string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private}))}
}
