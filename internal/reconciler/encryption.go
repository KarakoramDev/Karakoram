// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package reconciler

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/kms"
	"github.com/KarakoramDev/Karakoram/internal/redact"
)

const manualRotationCredentialUnavailable = "manual encryption rotation credential is unavailable after a control-plane restart, expiry or previous attempt; submit a new rotation request with a one-time credential"

func (m *Manager) rotateEncryption(ctx context.Context, p engine.Provider, rc *engine.Context, op *domain.Operation) (result engine.OpResult, rotationErr error) {
	result.Done = true
	c := rc.Cluster
	if c.Spec.Encryption == nil {
		return result, engine.Invalid("cluster is not encrypted")
	}
	rewrapped, keyVersion := 0, 0
	defer func() {
		if rotationErr != nil && rewrapped > 0 {
			rotationErr = fmt.Errorf("encryption rotation: KMS keyring rewrapped under key version %d (%d entries committed); %w; prior engine keys retained", keyVersion, rewrapped, rotationErr)
		}
		phase, message := "Succeeded", result.Message
		if rotationErr != nil {
			phase, message = "Failed", rotationErr.Error()
		}
		setEncryptionRotationStatus(c, op, phase, message, rc.Clock.Now())
	}()
	setEncryptionRotationStatus(c, op, "Running", "Rewrapping the keyring before rotating supported engine keys", rc.Clock.Now())
	if err := m.opts.Store.UpdateClusterState(ctx, c); err != nil {
		return result, errors.New("encryption rotation could not persist its running state")
	}
	provider, err := m.opts.Store.GetKMSProvider(ctx, c.Namespace, c.Spec.Encryption.KMS)
	if err != nil {
		return result, errors.New("encryption rotation could not load its KMS provider")
	}
	defer encryption.Zero(provider.Credential)
	credential := provider.Credential
	if c.Spec.Encryption.Mode == encryption.ModeManual {
		credential = engine.TakeEncryptionRotationCredential(op.ID)
		if len(credential) == 0 {
			return result, engine.Invalid(manualRotationCredentialUnavailable)
		}
		defer encryption.Zero(credential)
	}
	plugin, ok := kms.Lookup(provider.Type)
	if !ok {
		return result, engine.Invalid("KMS provider plugin is unavailable")
	}
	ks, err := plugin.Open(ctx, provider.Config, credential)
	if err != nil {
		return result, rotationKMSFailure(err)
	}
	defer ks.Close()
	identity, err := ks.Identity(ctx)
	if err != nil {
		return result, rotationKMSFailure(err)
	}
	entries, err := m.opts.Store.ListKeyring(ctx, c.Spec.Encryption.UID)
	if err != nil {
		return result, errors.New("encryption rotation could not load its keyring")
	}
	if len(entries) == 0 {
		return result, engine.Invalid("encryption keyring is unavailable")
	}
	key := domain.KMSKeyIdentity{Name: identity.Name, Version: identity.Version, MinDecryptVersion: identity.MinDecryptVersion, Rotatable: identity.Rotatable}
	keyVersion = key.Version
	for _, entry := range entries {
		if entry.Imported || entry.ClusterUID != c.Spec.Encryption.UID {
			continue
		}
		wrapped, err := ks.Rewrap(ctx, entry.Wrapped, encryption.WrapAAD(entry.ClusterUID, entry.ID))
		if err != nil {
			return result, rotationKMSFailure(err)
		}
		if err := m.opts.Store.RewrapKeyringEntry(ctx, entry.Owner, entry.ID, entry.Wrapped, wrapped, key, rc.Clock.Now()); err != nil {
			return result, errors.New("encryption rotation could not persist the rewrapped key")
		}
		rewrapped++
	}
	// No credential survives this attempt or appears in an operation checkpoint.
	if rotator, ok := p.(engine.EncryptionRotator); ok {
		if err := rotator.RotateEngineKeys(ctx, rc); err != nil {
			return result, fmt.Errorf("%s; check member health and submit a new rotation request", boundedMessage(redact.Diagnostic(err.Error()), 768))
		}
	}
	result.Message = fmt.Sprintf("KMS keyring rewrapped under key version %d; supported engine-key rotation completed", key.Version)
	return result, nil
}
func rotationKMSFailure(err error) error {
	switch {
	case errors.Is(err, kms.ErrUnreachable):
		return fmt.Errorf("encryption rotation: %w", kms.ErrUnreachable)
	case errors.Is(err, kms.ErrDenied):
		return fmt.Errorf("encryption rotation: %w", kms.ErrDenied)
	default:
		return errors.New("encryption rotation KMS operation failed")
	}
}

func setEncryptionRotationStatus(c *domain.Cluster, op *domain.Operation, phase, message string, at time.Time) {
	if c.Spec.Encryption == nil {
		return
	}
	if c.Status.Encryption == nil {
		c.Status.Encryption = &domain.ClusterEncryptionStatus{Mode: c.Spec.Encryption.Mode, KMS: c.Spec.Encryption.KMS}
	}
	c.Status.Encryption.LastRotation = &domain.KeyRotation{OperationID: op.ID, Phase: phase, At: at, Message: message}
	status := "False"
	if phase == "Running" {
		status = "True"
	}
	condition := domain.Condition{Type: "EncryptionKeyRotation", Status: status, Reason: phase, Message: message, LastTransitionTime: at}
	for i := range c.Status.Conditions {
		if c.Status.Conditions[i].Type == condition.Type {
			c.Status.Conditions[i] = condition
			return
		}
	}
	c.Status.Conditions = append(c.Status.Conditions, condition)
}
