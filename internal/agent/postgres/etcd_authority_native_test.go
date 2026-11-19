// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

//go:build native

package postgres

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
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

// Real etcd with production process arguments and mutual TLS: the member
// bearer path cannot change membership, while control-plane authorized
// changes of a configured target are applied exactly once.
func TestNativeEtcdMemberAuthorization(t *testing.T) {
	binary := os.Getenv("KARAKORAM_CITUS_ETCD")
	if binary == "" {
		t.Skip("set KARAKORAM_CITUS_ETCD to run native etcd acceptance")
	}
	const host = "127.0.0.95"
	ca, cert := authorityEtcdTLS(t, host)
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s := testSpec()
	s.Topology, s.Member, s.ListenHost = pgspec.TopologyHA, "member0", host
	s.Peers = []pgspec.Peer{{Name: s.Member, Host: host, Etcd: "voter"}}
	s.CAPEM, s.ServerCert = ca, cert
	s.Etcd = &pgspec.Etcd{InitialCluster: "member0=https://" + host + ":2380", State: "new", Token: filepath.Base(root)}
	s.EtcdMemberAuthority = pgspec.EncodeEtcdMemberAuthority(public)
	p := dataPaths(root)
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
	log, err := os.Create(filepath.Join(root, "etcd.log"))
	if err != nil {
		t.Fatal(err)
	}
	process := etcdProcess(s, p)
	cmd := exec.CommandContext(ctx, binary, process.Args...)
	cmd.Dir, cmd.Stdout, cmd.Stderr = process.Dir, log, log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = log.Close()
		if t.Failed() {
			data, _ := os.ReadFile(log.Name())
			t.Logf("etcd diagnostics:\n%s", data)
		}
	})
	runner := New()
	var listed pgspec.EtcdMemberResponse
	for ctx.Err() == nil {
		listed, err = runner.etcdMemberAction(ctx, s, pgspec.EtcdMemberRequest{Op: "list"})
		if err == nil && len(listed.Members) == 1 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil || listed.Challenge == "" {
		t.Fatalf("list: %+v %v", listed, err)
	}
	authorize := func(r pgspec.EtcdMemberRequest) pgspec.EtcdMemberRequest {
		t.Helper()
		listed, err := runner.etcdMemberAction(ctx, s, pgspec.EtcdMemberRequest{Op: "list"})
		if err != nil {
			t.Fatal(err)
		}
		if err := pgspec.SignEtcdMemberRequest(private, s.Scope, s.Member, listed.Challenge, listed.Membership, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	count := func() int {
		t.Helper()
		members, err := etcdMembers(ctx, s, pgspec.EtcdMemberRequest{Op: "list"})
		if err != nil {
			t.Fatal(err)
		}
		return len(members.Members)
	}
	// "localhost" is a resolvable member name whose learner never starts and
	// so never counts toward quorum.
	learner := pgspec.EtcdMemberRequest{Op: "add-learner", Name: "localhost", PeerURL: pgspec.EtcdPeerURL("localhost")}
	if _, err := runner.etcdMemberAction(ctx, s, learner); err == nil || count() != 1 {
		t.Fatalf("member bearer added a learner: %v", err)
	}
	added, err := runner.etcdMemberAction(ctx, s, authorize(learner))
	if err != nil || len(added.Members) != 2 {
		t.Fatalf("authorized add-learner: %+v %v", added, err)
	}
	id := ""
	for _, m := range added.Members {
		if m.Learner && len(m.PeerURL) == 1 && m.PeerURL[0] == learner.PeerURL {
			id = m.ID
		}
	}
	if id == "" {
		t.Fatalf("learner missing: %+v", added)
	}
	removal := pgspec.EtcdMemberRequest{Op: "remove", Name: "localhost", PeerURL: learner.PeerURL, MemberID: id}
	if _, err := runner.etcdMemberAction(ctx, s, pgspec.EtcdMemberRequest{Op: "remove", MemberID: id}); err == nil || count() != 2 {
		t.Fatalf("member bearer removed a member: %v", err)
	}
	mismatched := removal
	mismatched.MemberID = listed.Members[0].ID
	if _, err := runner.etcdMemberAction(ctx, s, authorize(mismatched)); err == nil || count() != 2 {
		t.Fatalf("authorized request for a mismatched ID: %v", err)
	}
	signed := authorize(removal)
	removed, err := runner.etcdMemberAction(ctx, s, signed)
	if err != nil || len(removed.Members) != 1 {
		t.Fatalf("authorized remove: %+v %v", removed, err)
	}
	if _, err := runner.etcdMemberAction(ctx, s, signed); err == nil || !strings.Contains(err.Error(), "already used") {
		t.Fatalf("replayed removal: %v", err)
	}
	t.Log("member bearer refused; authorized learner added and removed on real etcd; mismatched and replayed requests refused")
}

func authorityEtcdTLS(t *testing.T, host string) (string, *pgspec.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "native-etcd-authority-ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if ca, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "native-etcd"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP(host)}}
	if der, err = x509.CreateCertificate(rand.Reader, leaf, ca, &key.PublicKey, key); err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(caPEM), &pgspec.Certificate{CertPEM: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), KeyPEM: string(pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: private}))}
}
