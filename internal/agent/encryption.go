// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package agent

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agent/keybroker"
	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/kms"
)

var errEncryptionLocked = errors.New("encryption locked")

// Process-scoped, never persisted: manual delegations cannot cross agent restarts.
var encryptionSession = rand.Text()

type memberEncryption struct {
	mu          sync.RWMutex
	cfg         agentapi.EncryptionConfig
	client      *agentapi.Client
	dir         string
	status      agentapi.EncryptionStatus
	roots       map[string][]byte
	kv          map[string][]byte
	broker      *keybroker.Broker
	token       string
	cancel      context.CancelFunc
	done        chan struct{}
	wake        func()
	serveDone   chan error
	stopEngines func()
}

func (n *Node) Encryption() EncryptionRuntime { return n.a.Encryption() }

func (a *nodeAgent) Encryption() EncryptionRuntime {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.encryption == nil {
		return nil
	}
	return a.encryption
}

func (a *nodeAgent) encryptionGate() error {
	a.mu.RLock()
	m := a.encryption
	a.mu.RUnlock()
	if m != nil && !m.Ready() {
		return &RetryableApplyError{Err: errEncryptionLocked}
	}
	return nil
}

// Called under applyMu. Data-member encryption is immutable for its lifetime.
func (a *nodeAgent) ensureEncryption(c agentapi.MemberConfig) {
	if c.Role == "proxy" {
		// Older control planes attached database encryption to ProxySQL too.
		// Retire that runtime without waiting under applyMu: its shutdown
		// callback also takes applyMu and must not stop the corrected proxy.
		a.mu.Lock()
		old := a.encryption
		a.encryption = nil
		a.mu.Unlock()
		if old != nil {
			old.cancel()
			a.sup.resumeEncryption()
			a.encryptionRecovery = true
		}
		return
	}
	if c.Encryption == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.encryption != nil {
		return
	}
	ctx := a.runtimeContext
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	m := &memberEncryption{cfg: *c.Encryption, client: a.client, dir: filepath.Join(a.o.DataDir, encryption.BrokerDir), cancel: cancel, done: make(chan struct{}), status: agentapi.EncryptionStatus{Session: encryptionSession, State: encryption.StateLocked, Since: time.Now()}}
	m.stopEngines = func() { a.suspendEncryptionEngines(m) }
	m.wake = func() {
		select {
		case a.encryptionWake <- struct{}{}:
		default:
		}
	}
	a.encryption = m
	go m.run(ctx)
}

// Serialize suspension with applies and operator controls. Retain the accepted
// config even when no apply was pending, so a later unlock rebuilds credentials
// and process intent without requiring a changed control-plane config.
func (a *nodeAgent) suspendEncryptionEngines(m *memberEncryption) {
	_ = a.applyMu.LockContext(context.Background())
	defer a.applyMu.Unlock()
	a.mu.RLock()
	if a.encryption != m {
		a.mu.RUnlock()
		return
	}
	pending := a.applyRetry != nil
	a.mu.RUnlock()
	if !pending {
		a.retainApplyRetry(a.config(), &RetryableApplyError{Err: errEncryptionLocked})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a.sup.suspendEncryption(ctx)
	a.encryptionRecovery = true
}

// Only a full apply may release the launch fence after a new unlock. Old
// automatic retry intent is discarded before render/configure/start runs.
func (a *nodeAgent) prepareEncryptionApply() error {
	if a.Encryption() == nil {
		return nil
	}
	if err := a.encryptionGate(); err != nil {
		return err
	}
	a.sup.resumeEncryption()
	return nil
}

func (m *memberEncryption) Ready() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.status.State == encryption.StateUnlocked && m.status.BrokerReady
}
func (m *memberEncryption) BrokerURL() string { return "https://" + encryption.BrokerAddress }
func (m *memberEncryption) CAFile() string    { return filepath.Join(m.dir, encryption.BrokerCAFile) }
func (m *memberEncryption) TokenFile() string {
	return filepath.Join(m.dir, encryption.BrokerTokenFile)
}
func (m *memberEncryption) Token() string       { m.mu.RLock(); defer m.mu.RUnlock(); return m.token }
func (m *memberEncryption) ActiveEntry() string { return m.cfg.Active }
func (m *memberEncryption) BackupKey(entry, purpose string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.status.BrokerReady {
		return nil, errEncryptionLocked
	}
	if entry == "" {
		entry = m.cfg.Active
	}
	for _, e := range m.cfg.Keyring {
		if e.ID == entry {
			return encryption.Derive(m.roots[entry], e.ClusterUID, purpose)
		}
	}
	return nil, errors.New("encryption keyring entry unavailable")
}
func (m *memberEncryption) EngineKey(mount, path string, version int) (map[string]any, bool) {
	m.mu.RLock()
	b := m.broker
	m.mu.RUnlock()
	if b == nil || mount != encryption.BrokerMount {
		return nil, false
	}
	return b.Lookup(path, version)
}

func (m *memberEncryption) EngineKeyContext(ctx context.Context, mount, path string, version int) (map[string]any, bool) {
	m.mu.RLock()
	b := m.broker
	m.mu.RUnlock()
	if b == nil || mount != encryption.BrokerMount {
		return nil, false
	}
	return b.LookupContext(ctx, path, version)
}
func (m *memberEncryption) snapshot() *agentapi.EncryptionStatus {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.status
	s.Unlocked = append([]string(nil), s.Unlocked...)
	return &s
}
func (a *nodeAgent) encryptionStatus() *agentapi.EncryptionStatus {
	a.mu.RLock()
	m := a.encryption
	a.mu.RUnlock()
	if m == nil {
		return nil
	}
	return m.snapshot()
}
func (m *memberEncryption) state(state, reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.status.State != state {
		m.status.Since = time.Now()
	}
	m.status.State, m.status.Reason = state, reason
}
func (m *memberEncryption) clear() {
	// Close without holding mu: outstanding broker requests can be using Store.
	m.mu.Lock()
	b := m.broker
	m.broker = nil
	m.status.BrokerReady = false
	m.mu.Unlock()
	if b != nil {
		_ = b.Close()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range m.roots {
		encryption.Zero(k)
	}
	for _, k := range m.kv {
		encryption.Zero(k)
	}
	m.roots, m.kv, m.token, m.status.Unlocked = nil, nil, "", nil
	_ = os.Remove(m.TokenFile())
}
func (m *memberEncryption) close() {
	m.cancel()
	<-m.done
	m.state(encryption.StateLocked, "agent stopped")
}
func (m *memberEncryption) run(ctx context.Context) {
	defer close(m.done)
	defer func() {
		if m.stopEngines != nil {
			m.stopEngines()
		}
		m.clear()
	}()
	delay := 5 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		m.state(encryption.StateUnlocking, "")
		err := m.unlock(ctx)
		if err == nil {
			m.state(encryption.StateUnlocked, "")
			if m.wake != nil {
				m.wake()
			}
			err = m.superviseBroker(ctx)
			if ctx.Err() != nil {
				return
			}
			// Keep keys and the Unlocked report until every engine child is reaped.
			if m.stopEngines != nil {
				m.stopEngines()
			}
		}
		m.clear()
		state, reason := encryption.StateKMSUnreachable, "key service unavailable"
		var remote *agentapi.EncryptionError
		if errors.As(err, &remote) && remote.Code == agentapi.EncryptionErrLocked {
			state, reason = encryption.StateLocked, "awaiting unlock"
			delay = 5 * time.Second
		}
		if errors.Is(err, kms.ErrDelegationSpent) {
			state, reason = encryption.StateLocked, "delegation already redeemed or expired"
			delay = 5 * time.Second
		}
		if errors.Is(err, kms.ErrKeyNotFound) || (errors.As(err, &remote) && remote.Code == agentapi.EncryptionErrKMSKeyNotFound) {
			state, reason = encryption.StateKMSKeyNotFound, "configured KMS key not found"
		}
		if errors.Is(err, kms.ErrKeyMismatch) || errors.Is(err, encryption.ErrRecord) {
			state, reason = encryption.StateKeyMismatch, "key verification failed"
		}
		m.state(state, reason)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if state != encryption.StateLocked {
			delay = min(delay*2, 30*time.Second)
		}
	}
}

// superviseBroker preserves the broker object, token and certificate across
// listener failures. Only repeated failures require stopping the engine runtime.
func (m *memberEncryption) superviseBroker(ctx context.Context) error {
	failures := 0
	started := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-m.serveDone:
		}
		m.mu.Lock()
		m.status.BrokerReady = false
		m.mu.Unlock()
		if time.Since(started) >= 5*time.Second {
			failures = 0
		}
		for {
			failures++
			if failures > 3 {
				return kms.ErrUnreachable
			}
			timer := time.NewTimer(time.Duration(failures) * 250 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			ln, err := net.Listen("tcp", encryption.BrokerAddress)
			if err != nil {
				continue
			}
			m.mu.RLock()
			b := m.broker
			m.mu.RUnlock()
			started = time.Now()
			m.mu.Lock()
			m.status.BrokerReady = true
			m.mu.Unlock()
			go m.serveBroker(b, ln, m.serveDone)
			break
		}
	}
}

func (m *memberEncryption) serveBroker(b *keybroker.Broker, ln net.Listener, done chan<- error) {
	err := b.Serve(ln)
	m.mu.Lock()
	if m.broker == b {
		m.status.BrokerReady = false
	}
	m.mu.Unlock()
	done <- err
}
func (m *memberEncryption) unlock(ctx context.Context) error {
	ids := make([]string, len(m.cfg.Keyring))
	for i, e := range m.cfg.Keyring {
		ids[i] = e.ID
	}
	response, err := m.client.EncryptionUnlock(ctx, agentapi.EncryptionUnlockRequest{Entries: ids, Session: m.status.Session})
	defer func() {
		for _, d := range response.Delegations {
			encryption.Zero(d.Handle)
		}
	}()
	if err != nil {
		return err
	}
	plugin, ok := kms.Lookup(m.cfg.KMS.Type)
	if !ok {
		return kms.ErrInvalidConfig
	}
	roots, kv := map[string][]byte{}, map[string][]byte{}
	m.mu.Lock()
	m.roots, m.kv = roots, kv
	m.mu.Unlock()
	for _, e := range m.cfg.Keyring {
		var handle []byte
		for _, d := range response.Delegations {
			if d.Entry == e.ID {
				if handle != nil {
					return kms.ErrKeyMismatch
				}
				handle = d.Handle
			}
		}
		if len(handle) == 0 {
			return kms.ErrDelegationSpent
		}
		root, err := plugin.Redeem(ctx, m.cfg.KMS.Public, handle, encryption.WrapAAD(e.ClusterUID, e.ID))
		if err != nil {
			encryption.Zero(root)
			return err
		}
		if len(root) != encryption.CRKSize || !encryption.CheckKCV(root, e.KCV) {
			encryption.Zero(root)
			return kms.ErrKeyMismatch
		}
		key, err := encryption.Derive(root, e.ClusterUID, encryption.PurposeKV)
		if err != nil {
			encryption.Zero(root)
			return err
		}
		m.mu.Lock()
		roots[e.ID], kv[e.ID] = root, key
		m.mu.Unlock()
	}
	if kv[m.cfg.Active] == nil {
		return kms.ErrKeyMismatch
	}
	records, err := m.client.EncryptionKV(ctx, "", "")
	if err != nil {
		return err
	}
	initial := map[string][]keybroker.Version{}
	defer func() {
		for _, versions := range initial {
			for _, v := range versions {
				encryption.Zero(v.Data)
			}
		}
	}()
	for _, r := range records.Records {
		if r.Mount != encryption.BrokerMount {
			return encryption.ErrRecord
		}
		v, err := m.open(r)
		if err != nil {
			return err
		}
		initial[r.Path] = append(initial[r.Path], v)
	}
	cert, ca, err := keybroker.NewEphemeralTLS()
	if err != nil {
		return err
	}
	random := make([]byte, 32)
	if _, err = rand.Read(random); err != nil {
		return err
	}
	token := hex.EncodeToString(random)
	encryption.Zero(random)
	if err = os.MkdirAll(m.dir, 0700); err != nil {
		return err
	}
	if err = atomicWrite(m.CAFile(), ca, 0644); err != nil {
		return err
	}
	if err = atomicWrite(m.TokenFile(), []byte(token), 0600); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", encryption.BrokerAddress)
	if err != nil {
		return err
	}
	b := keybroker.New(keybroker.Config{Mount: encryption.BrokerMount, Token: token, Certificate: cert}, m, initial)
	// The listener is bound before Ready is published. Serve owns TLS handshakes.
	m.mu.Lock()
	m.broker, m.token = b, token
	m.mu.Unlock()
	m.serveDone = make(chan error, 1)
	done := m.serveDone
	m.mu.Lock()
	m.status.BrokerReady = true
	m.status.State, m.status.Reason, m.status.Since = encryption.StateUnlocked, "", time.Now()
	m.status.Unlocked = ids
	m.mu.Unlock()
	go m.serveBroker(b, ln, done)
	return nil
}
func (m *memberEncryption) open(r agentapi.EncryptionKVRecord) (keybroker.Version, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, e := range m.cfg.Keyring {
		if e.ID == r.Entry {
			data, err := encryption.OpenRecord(m.kv[e.ID], r.Sealed, encryption.RecordAAD(e.ClusterUID, e.ID, r.Mount, r.Path, r.Version))
			return keybroker.Version{Version: r.Version, Data: data, CreatedAt: r.CreatedAt, DeletedAt: r.DeletedAt}, err
		}
	}
	return keybroker.Version{}, encryption.ErrRecord
}
func (m *memberEncryption) Put(ctx context.Context, mount, path string, version int, cas *int, data []byte) (time.Time, error) {
	m.mu.RLock()
	var sealed []byte
	var err error
	for _, e := range m.cfg.Keyring {
		if e.ID == m.cfg.Active {
			sealed, err = encryption.SealRecord(m.kv[e.ID], data, encryption.RecordAAD(e.ClusterUID, e.ID, mount, path, version))
			break
		}
	}
	m.mu.RUnlock()
	if err != nil {
		return time.Time{}, err
	}
	if sealed == nil {
		return time.Time{}, errEncryptionLocked
	}
	r, err := m.client.EncryptionKVPut(ctx, agentapi.EncryptionKVPut{Mount: mount, Path: path, Version: version, CAS: cas, Entry: m.cfg.Active, Sealed: sealed})
	var remote *agentapi.EncryptionError
	if errors.As(err, &remote) && remote.Code == agentapi.EncryptionErrConflict {
		err = keybroker.ErrConflict
	}
	return r.CreatedAt, err
}
func (m *memberEncryption) Delete(ctx context.Context, mount, path string, versions []int) error {
	return m.client.EncryptionKVDelete(ctx, agentapi.EncryptionKVDelete{Mount: mount, Path: path, Versions: versions})
}
func (m *memberEncryption) Fetch(ctx context.Context, mount, path string) ([]keybroker.Version, error) {
	records, err := m.client.EncryptionKV(ctx, mount, path)
	if err != nil {
		return nil, err
	}
	out := make([]keybroker.Version, 0, len(records.Records))
	for _, r := range records.Records {
		if r.Mount != mount || r.Path != path {
			err = encryption.ErrRecord
		} else {
			var v keybroker.Version
			v, err = m.open(r)
			if err == nil {
				out = append(out, v)
			}
		}
		if err != nil {
			for _, v := range out {
				encryption.Zero(v.Data)
			}
			return nil, err
		}
	}
	return out, nil
}

func (m *memberEncryption) List(ctx context.Context, mount string) ([]string, error) {
	result, err := m.client.EncryptionPaths(ctx, mount)
	return result.Paths, err
}
