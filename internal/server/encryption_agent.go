// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package server

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/agentapi"
	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/store"
)

func encryptionDataMembers(p engine.Provider, c *domain.Cluster) []string {
	if source, ok := p.(interface {
		DataMembers(*domain.Cluster) []string
	}); ok {
		return source.DataMembers(c)
	}
	return nil
}
func sameEncryption(a, b *domain.EncryptionSpec) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Mode == b.Mode && a.KMS == b.KMS && a.AcknowledgeDataLoss == b.AcknowledgeDataLoss && len(b.Credential) == 0
}
func decodeEncryptionBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 128<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		_ = fail(http.StatusBadRequest, "invalid_request", "Invalid encryption request").write(w)
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		_ = fail(http.StatusBadRequest, "invalid_request", "Invalid encryption request").write(w)
		return false
	}
	return true
}
func (s *Server) encryptionRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST "+agentapi.EncryptionUnlockPath, s.agentEncryption)
	mux.HandleFunc("GET "+agentapi.EncryptionKVPath, s.agentEncryption)
	mux.HandleFunc("GET "+agentapi.EncryptionKVPathsPath, s.agentEncryption)
	mux.HandleFunc("PUT "+agentapi.EncryptionKVPath, s.agentEncryption)
	mux.HandleFunc("POST "+agentapi.EncryptionKVDeletePath, s.agentEncryption)
}
func (s *Server) agentEncryption(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	token, authenticated := s.authenticateAgent(w, r)
	if !authenticated {
		return
	}
	c, err := s.Store.GetCluster(r.Context(), domain.ClusterRef{Namespace: token.Namespace, Name: token.Cluster})
	if err != nil {
		_ = s.failure(err).write(w)
		return
	}
	if c.Spec.Encryption == nil {
		_ = fail(http.StatusNotFound, agentapi.EncryptionErrNotEncrypted, "Cluster is not encrypted").write(w)
		return
	}
	p, err := s.Registry.Get(c.Spec.Provider)
	if err != nil {
		_ = s.failure(err).write(w)
		return
	}
	if !slices.Contains(encryptionDataMembers(p, c), token.Member) {
		_ = fail(http.StatusForbidden, "forbidden", "Member is not an encrypted data member").write(w)
		return
	}
	// The persisted member identity is also the authorization scope. Request
	// bodies and query strings can never select an owner or cluster.
	owner := c.Spec.Encryption.UID
	if r.URL.Path == agentapi.EncryptionUnlockPath {
		s.agentEncryptionUnlock(w, r, c, token.Member)
		return
	}
	if r.URL.Path == agentapi.EncryptionKVPathsPath {
		mount := r.URL.Query().Get("mount")
		if mount != encryption.BrokerMount {
			_ = fail(http.StatusBadRequest, "invalid_request", "Invalid encrypted key mount").write(w)
			return
		}
		paths, err := s.Store.ListEncryptionKVPaths(r.Context(), owner, mount)
		if err != nil {
			_ = s.failure(err).write(w)
			return
		}
		_ = ok(agentapi.EncryptionKVPaths{Paths: paths}).write(w)
		return
	}
	switch {
	case r.Method == http.MethodGet:
		records, err := s.Store.ListEncryptionKV(r.Context(), owner, r.URL.Query().Get("mount"), r.URL.Query().Get("path"))
		if err != nil {
			_ = s.failure(err).write(w)
			return
		}
		if records == nil {
			records = []agentapi.EncryptionKVRecord{}
		}
		_ = ok(agentapi.EncryptionKVList{Records: records}).write(w)
	case r.Method == http.MethodPut:
		var req agentapi.EncryptionKVPut
		if !decodeEncryptionBody(w, r, &req) {
			return
		}
		if !validEncryptionKVPath(req.Mount, req.Path) || req.Version < 1 || len(req.Sealed) < 28 || req.Entry != owner+"-1" || (req.CAS != nil && *req.CAS < 0) {
			_ = fail(http.StatusBadRequest, "invalid_request", "Invalid encrypted key record").write(w)
			return
		}
		record := agentapi.EncryptionKVRecord{Mount: req.Mount, Path: req.Path, Version: req.Version, Entry: req.Entry, Sealed: req.Sealed, CreatedAt: time.Now().UTC()}
		err := s.Store.PutEncryptionKV(r.Context(), owner, record, req.CAS)
		if errors.Is(err, store.ErrConflict) {
			_ = fail(http.StatusConflict, agentapi.EncryptionErrConflict, "Encrypted key version conflict").write(w)
			return
		}
		if err != nil {
			_ = s.failure(err).write(w)
			return
		}
		_ = ok(record).write(w)
	case r.URL.Path == agentapi.EncryptionKVDeletePath:
		var req agentapi.EncryptionKVDelete
		if !decodeEncryptionBody(w, r, &req) {
			return
		}
		if !validEncryptionKVPath(req.Mount, req.Path) || slices.ContainsFunc(req.Versions, func(v int) bool { return v < 1 }) {
			_ = fail(http.StatusBadRequest, "invalid_request", "Invalid encrypted key deletion").write(w)
			return
		}
		if err := s.Store.DeleteEncryptionKV(r.Context(), owner, req.Mount, req.Path, req.Versions); err != nil {
			_ = s.failure(err).write(w)
			return
		}
		_ = response{status: http.StatusNoContent}.write(w)
	}
}
func validEncryptionKVPath(mount, path string) bool {
	return mount == encryption.BrokerMount && path != "" && len(path) <= 4096 && !strings.ContainsRune(path, 0)
}
func (s *Server) agentEncryptionUnlock(w http.ResponseWriter, r *http.Request, c *domain.Cluster, member string) {
	var req agentapi.EncryptionUnlockRequest
	if !decodeEncryptionBody(w, r, &req) {
		return
	}
	key := encryptionMemberKey(c.Spec.Encryption.UID, member)
	s.encryptionState.Lock()
	now := time.Now()
	if last := s.polls[key]; !last.IsZero() && now.Sub(last) < time.Second {
		s.encryptionState.Unlock()
		w.Header().Set("Retry-After", "1")
		_ = fail(http.StatusTooManyRequests, "rate_limited", "Unlock request is rate limited").write(w)
		return
	}
	// Bound rate-limiter memory to active polling identities without a worker.
	if !now.Before(s.nextPollCleanup) {
		for identity, last := range s.polls {
			if now.Sub(last) > time.Minute {
				delete(s.polls, identity)
			}
		}
		s.nextPollCleanup = now.Add(time.Minute)
	}
	s.polls[key] = now
	s.encryptionState.Unlock()
	entries, err := s.Store.ListKeyring(r.Context(), c.Spec.Encryption.UID)
	if err != nil {
		_ = s.failure(err).write(w)
		return
	}
	if len(req.Entries) != len(entries) || len(entries) == 0 {
		_ = fail(http.StatusBadRequest, "invalid_request", "Unlock requires every keyring entry exactly once").write(w)
		return
	}
	requested := make(map[string]bool, len(req.Entries))
	for _, id := range req.Entries {
		if requested[id] {
			_ = fail(http.StatusBadRequest, "invalid_request", "Duplicate keyring entry").write(w)
			return
		}
		requested[id] = true
	}
	for _, entry := range entries {
		if !requested[entry.ID] {
			_ = fail(http.StatusBadRequest, "invalid_request", "Unknown keyring entry").write(w)
			return
		}
	}
	var delegations []agentapi.EncryptionDelegation
	if c.Spec.Encryption.Mode == encryption.ModeManual {
		s.expireDelegations()
		s.encryptionState.Lock()
		session := ""
		for _, status := range c.Status.Members {
			if status.Name == member {
				session = status.Agent.EncryptionSession
				break
			}
		}
		if s.sessions[key] != session {
			for _, d := range s.pending[key] {
				encryption.Zero(d.Handle)
			}
			delete(s.pending, key)
			delete(s.sessions, key)
		} else if req.Session != "" && s.sessions[key] == req.Session {
			delegations = s.pending[key]
			delete(s.pending, key)
			delete(s.sessions, key)
		}
		s.encryptionState.Unlock()
		if len(delegations) == 0 {
			_ = fail(http.StatusLocked, agentapi.EncryptionErrLocked, "Waiting for a human unlock request").write(w)
			return
		}
	} else {
		provider, err := s.Store.GetKMSProvider(r.Context(), c.Namespace, c.Spec.Encryption.KMS)
		if err != nil {
			_ = s.failure(err).write(w)
			return
		}
		defer encryption.Zero(provider.Credential)
		ks, err := openKMS(r.Context(), provider, provider.Credential)
		if err != nil {
			_ = kmsAgentFailure(err).write(w)
			return
		}
		defer ks.Close()
		for _, entry := range entries {
			d, err := ks.Delegate(r.Context(), entry.Wrapped, encryption.WrapAAD(entry.ClusterUID, entry.ID), 5*time.Minute)
			if err != nil {
				for _, d := range delegations {
					encryption.Zero(d.Handle)
				}
				_ = kmsAgentFailure(err).write(w)
				return
			}
			delegations = append(delegations, agentapi.EncryptionDelegation{Entry: entry.ID, Handle: d.Handle, ExpiresAt: d.ExpiresAt})
		}
	}
	defer func() {
		for _, d := range delegations {
			encryption.Zero(d.Handle)
		}
	}()
	_ = ok(agentapi.EncryptionUnlockResponse{Delegations: delegations}).write(w)
}
