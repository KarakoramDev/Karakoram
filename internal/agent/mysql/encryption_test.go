// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package mysql

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine/mysql/myspec"
)

func TestEncryptionRendering(t *testing.T) {
	for _, galera := range []bool{false, true} {
		s := coreTestSpec()
		if galera {
			s.Galera = &myspec.Galera{Peers: []myspec.Peer{{Name: s.Member, Host: "mysql1", Port: 4567}}, GCacheSize: "128M"}
		}
		p := dataPaths(t.TempDir())
		plain := renderConfig(s, p)
		for _, option := range encryptedServerOptions {
			if strings.Contains(plain, option+"=") {
				t.Fatalf("unencrypted configuration added %s", option)
			}
		}
		if strings.Contains(renderAccounts(s), "ALTER TABLESPACE") || len(keyringBackupArgs(s)) != 0 {
			t.Fatal("unencrypted startup/backup changed")
		}
		s.Encrypted = true
		s.Parameters = map[string]string{"default_table_encryption": "OFF", "binlog_encryption": "OFF"}
		text := renderConfig(s, p)
		for _, option := range encryptedServerOptions {
			if !strings.Contains(text, "\n"+option+"=\"ON\"\n") {
				t.Fatalf("missing protected encryption setting %s", option)
			}
		}
		if galera && !strings.Contains(text, ";gcache.encryption=yes;allocator.disk_pages_encryption=yes") {
			t.Fatal("Galera caches not encrypted")
		}
		sql := renderAccounts(s)
		if alter, create := strings.Index(sql, "ALTER TABLESPACE mysql ENCRYPTION='Y';"), strings.Index(sql, "CREATE USER"); alter < 0 || alter > create {
			t.Fatal("mysql tablespace must be encrypted before accounts exist")
		}
		for _, option := range encryptedServerOptions {
			if err := myspec.ValidateParameters(map[string]string{option: "OFF"}); err == nil {
				t.Fatalf("accepted encryption override %s", option)
			}
		}
	}
}

func TestTempFileConfigurationBoundary(t *testing.T) {
	s := coreTestSpec()
	s.Encrypted = true
	s.Parameters = map[string]string{"encrypt_tmp_files": "OFF", "innodb_temp_tablespace_encrypt": "OFF"}
	text := renderConfig(s, dataPaths(t.TempDir()))
	for _, name := range []string{"encrypt_tmp_files", "innodb_temp_tablespace_encrypt"} {
		if !strings.Contains(text, "\n"+name+"=\"ON\"\n") {
			t.Fatalf("encrypted render did not protect %s", name)
		}
	}
	// Memory-mapped TempTable storage bypasses the encrypted filesort I/O
	// path. Keep its enabling knobs and arbitrary scratch paths unsupported.
	for _, name := range []string{"temptable_max_mmap", "temptable_use_mmap", "tmpdir", "innodb_tmpdir", "general_log"} {
		if err := myspec.ValidateParameters(map[string]string{name: "1"}); err == nil {
			t.Fatalf("accepted unsupported temporary/log parameter %s", name)
		}
	}
	// Slow-query logging is deliberately supported, with plaintext exposure
	// documented rather than silently removing an operator diagnostic.
	if err := myspec.ValidateParameters(map[string]string{"slow_query_log": "ON"}); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactLocalKeyringConfigRewritesToken(t *testing.T) {
	s := coreTestSpec()
	s.Encrypted = true
	s.ServerDir = t.TempDir()
	s.Galera = &myspec.Galera{}
	for _, dir := range []string{"bin", "lib/plugin", "bin/pxc_extra/pxb-8.4/lib/xtrabackup/plugin"} {
		if err := os.MkdirAll(filepath.Join(s.ServerDir, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, token := range []string{"first-unlock", "second-unlock"} {
		if err := writeKeyringConfig(s, "https://127.0.0.1:8215", "/public/broker-ca.pem", token); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(keyringConfigPath(s))
		if err != nil {
			t.Fatal(err)
		}
		var config map[string]string
		if err := json.Unmarshal(raw, &config); err != nil {
			t.Fatal(err)
		}
		if config["token"] != token || config["vault_ca"] != "/public/broker-ca.pem" || config["secret_mount_point"] != encryption.BrokerMount || config["secret_mount_point_version"] != "2" {
			t.Fatal("unexpected keyring configuration")
		}
		info, err := os.Stat(keyringConfigPath(s))
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatal("keyring configuration permissions", err)
		}
	}
	link, err := os.Readlink(filepath.Join(s.ServerDir, "bin/pxc_extra/pxb-8.4/lib/plugin"))
	if err != nil || link != "xtrabackup/plugin" {
		t.Fatal("bundled SST plugin path", err)
	}
	manifest, err := os.ReadFile(filepath.Join(s.ServerDir, "bin/mysqld.my"))
	if err != nil || string(manifest) != `{"components":"file://component_keyring_vault"}` {
		t.Fatal("global manifest", err)
	}
	args := keyringBackupArgs(s)
	if len(args) != 2 || args[0] != "--component-keyring-config="+keyringConfigPath(s) || strings.Contains(strings.Join(args, " "), "second-unlock") {
		t.Fatal("keyring arguments must carry paths, not credentials")
	}
}

// TestEncryptionBrokerBearerSessionLifetime in agent covers actual unlocks
// for both custody modes, including replacement over an uncleared data volume.
// This test uses synthetic broker sessions, not an agent restart. It exercises
// the real renderer, retained SST residue and re-rendering for a new session.
func TestKeyringBearerSessionLifetime(t *testing.T) {
	for _, scenario := range []string{"clear", "reunlock", "restart"} {
		t.Run(scenario, func(t *testing.T) {
			s := coreTestSpec()
			s.Encrypted = true
			s.ServerDir = t.TempDir() // Container-local artifacts, not DATA_DIR.
			dataDir := t.TempDir()
			for _, dir := range []string{"bin", "lib/plugin"} {
				if err := os.MkdirAll(filepath.Join(s.ServerDir, dir), 0700); err != nil {
					t.Fatal(err)
				}
			}
			start := func(token string) (*keybroker.Broker, *http.Client, string) {
				t.Helper()
				cert, ca, err := keybroker.NewEphemeralTLS()
				if err != nil {
					t.Fatal(err)
				}
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				b := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: token, Certificate: cert}, nil, nil)
				done := make(chan error, 1)
				go func() { done <- b.Serve(ln) }()
				t.Cleanup(func() {
					_ = b.Close()
					<-done
				})
				roots := x509.NewCertPool()
				if !roots.AppendCertsFromPEM(ca) {
					t.Fatal("invalid broker CA")
				}
				tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}}
				t.Cleanup(tr.CloseIdleConnections)
				return b, &http.Client{Transport: tr, Timeout: time.Second}, "https://" + ln.Addr().String()
			}
			request := func(c *http.Client, url, token string) (*http.Response, error) {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url+"/v1/auth/token/lookup-self", nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("X-Vault-Token", token)
				return c.Do(req)
			}
			status := func(c *http.Client, url, token string, want int) {
				t.Helper()
				response, err := request(c, url, token)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != want {
					t.Fatalf("broker status = %d, want %d", response.StatusCode, want)
				}
			}
			b, oldClient, oldURL := start("first-session-bearer")
			if err := writeKeyringConfig(s, oldURL, "/public/broker-ca.pem", "first-session-bearer"); err != nil {
				t.Fatal(err)
			}
			rendered, err := os.ReadFile(keyringConfigPath(s))
			if err != nil {
				t.Fatal(err)
			}
			staging := filepath.Join(dataDir, "mysql", "sst-xb-tmpdir")
			if err := os.MkdirAll(staging, 0700); err != nil {
				t.Fatal(err)
			}
			staged := filepath.Join(staging, "component_keyring_vault.cnf")
			// PXC's SST script copies the component CNF into this directory.
			if err := os.WriteFile(staged, rendered, 0600); err != nil {
				t.Fatal(err)
			}
			tokenPath := filepath.Join(dataDir, encryption.BrokerDir, encryption.BrokerTokenFile)
			if err := os.MkdirAll(filepath.Dir(tokenPath), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(tokenPath, []byte("first-session-bearer"), 0600); err != nil {
				t.Fatal(err)
			}
			tokens := make(map[string]string)
			for name, path := range map[string]string{"artifact": keyringConfigPath(s), "sst": staged} {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var config map[string]string
				if err := json.Unmarshal(raw, &config); err != nil {
					t.Fatal(err)
				}
				tokens[name] = config["token"]
				status(oldClient, oldURL, tokens[name], http.StatusOK)
			}
			persisted, err := os.ReadFile(tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			tokens["broker-token"] = string(persisted)
			status(oldClient, oldURL, tokens["broker-token"], http.StatusOK)
			if err := b.Close(); err != nil {
				t.Fatal(err)
			}
			// No agent clear runs here: all three old copies remain on disk.
			for _, path := range []string{tokenPath, keyringConfigPath(s), staged} {
				if _, err := os.Stat(path); err != nil {
					t.Fatal("session shutdown removed retained copy", err)
				}
			}
			for name, token := range tokens {
				t.Run(name, func(t *testing.T) {
					// Close removes the listener; closed-handler HTTP 503 is
					// separately asserted by TestClosedBrokerRejectsBearer.
					if response, err := request(oldClient, oldURL, token); !errors.Is(err, syscall.ECONNREFUSED) {
						if response != nil {
							response.Body.Close()
						}
						t.Fatal("closed broker did not refuse the connection", err)
					}
				})
			}
			if scenario == "clear" {
				return
			}
			_, newClient, newURL := start("second-session-bearer")
			// Recover the stale volume copies before the replacement session
			// publishes its current token and re-renders the artifact config.
			retained, err := os.ReadFile(tokenPath)
			if err != nil {
				t.Fatal(err)
			}
			tokens["broker-token"] = string(retained)
			if err := os.WriteFile(tokenPath, []byte("second-session-bearer"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := writeKeyringConfig(s, newURL, "/public/broker-ca.pem", "second-session-bearer"); err != nil {
				t.Fatal(err)
			}
			current, err := os.ReadFile(keyringConfigPath(s))
			if err != nil {
				t.Fatal(err)
			}
			var config map[string]string
			if err := json.Unmarshal(current, &config); err != nil {
				t.Fatal(err)
			}
			if config["token"] != "second-session-bearer" {
				t.Fatal("artifact configuration did not receive the new bearer")
			}
			stale, err := os.ReadFile(staged)
			if err != nil || string(stale) != string(rendered) {
				t.Fatal("replacement session changed interrupted SST residue", err)
			}
			status(newClient, newURL, config["token"], http.StatusOK)
			for name, token := range tokens {
				t.Run(name+"/new-session", func(t *testing.T) {
					status(newClient, newURL, token, http.StatusForbidden)
					status(newClient, newURL, "second-session-bearer", http.StatusOK)
				})
			}
		})
	}
}

func TestEncryptionConfigMustMatchSpec(t *testing.T) {
	s := coreTestSpec()
	for _, encrypted := range []bool{false, true} {
		s.Encrypted = encrypted
		raw, _ := json.Marshal(s)
		c := agentapi.MemberConfig{Engine: "mysql", Member: s.Member, Role: s.Role, EngineSpec: raw}
		if !encrypted {
			c.Encryption = &agentapi.EncryptionConfig{}
		}
		if _, err := decodeSpec(c); err == nil {
			t.Fatal("accepted inconsistent encryption configuration")
		}
	}
}

func TestEncryptionRotationIncludesPXCKey(t *testing.T) {
	s := coreTestSpec()
	statements := encryptionRotationStatements(s)
	if len(statements) != 2 || statements[0] != "ALTER INSTANCE ROTATE INNODB MASTER KEY" || statements[1] != "ALTER INSTANCE ROTATE BINLOG MASTER KEY" {
		t.Fatal("incorrect MySQL rotation statements")
	}
	s.Galera = &myspec.Galera{}
	statements = encryptionRotationStatements(s)
	if len(statements) != 3 || statements[2] != "ALTER INSTANCE ROTATE GCACHE MASTER KEY" {
		t.Fatal("PXC rotation must rotate the Galera master key too")
	}
}
