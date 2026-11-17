// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/KarakoramDev/Karakoram/internal/domain"
	"github.com/KarakoramDev/Karakoram/internal/encryption"
	"github.com/KarakoramDev/Karakoram/internal/engine"
	"github.com/KarakoramDev/Karakoram/internal/kms"
	"github.com/KarakoramDev/Karakoram/internal/redact"
)

const manualRotationCredentialUnavailable = "manual encryption rotation credential is unavailable after a control-plane restart, expiry or previous attempt; submit a new rotation request with a one-time credential"

// Remote effects and SQLite cannot commit together. Consume the attempt before
// contacting KMS or any engine member, and never replay an interrupted attempt.
type encryptionRotationCheckpoint struct {
	AttemptConsumed bool     `json:"attemptConsumed"`
	KeyVersion      int      `json:"keyVersion,omitempty"`
	Rewrapped       int      `json:"rewrapped,omitempty"`
	MembersDone     []string `json:"membersDone,omitempty"`
}

func interruptedEncryptionRotation(op *domain.Operation) error {
	if len(op.Checkpoint) == 0 {
		return nil
	}
	var cp encryptionRotationCheckpoint
	if err := json.Unmarshal(op.Checkpoint, &cp); err != nil || !cp.AttemptConsumed {
		return engine.Invalid("encryption rotation checkpoint is invalid; inspect the previous attempt before submitting a new rotation request")
	}
	message := "encryption rotation: previous attempt was interrupted; outcome may be partial"
	if cp.Rewrapped > 0 {
		message += fmt.Sprintf("; KMS keyring rewrapped under key version %d (%d entries committed)", cp.KeyVersion, cp.Rewrapped)
	}
	if len(cp.MembersDone) > 0 {
		message += "; engine-key rotation completed on members: " + strings.Join(cp.MembersDone, ", ")
	}
	return engine.Invalid("%s; inspect member health and submit a new rotation request; prior engine keys retained", message)
}

func (m *Manager) checkpointEncryptionRotation(ctx context.Context, rc *engine.Context, op *domain.Operation, cp encryptionRotationCheckpoint, message string) error {
	if err := prepareEncryptionRotationCheckpoint(rc, op, cp, message); err != nil {
		return err
	}
	return m.opts.Store.UpdateOperationAndClusterState(ctx, op, rc.Cluster)
}

func prepareEncryptionRotationCheckpoint(rc *engine.Context, op *domain.Operation, cp encryptionRotationCheckpoint, message string) error {
	raw, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	op.Checkpoint = raw
	op.Phase = domain.PhaseRunning
	op.Message = message
	setEncryptionRotationStatus(rc.Cluster, op, "Running", message, rc.Clock.Now())
	return nil
}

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
	if err := interruptedEncryptionRotation(op); err != nil {
		return result, err
	}
	cp := encryptionRotationCheckpoint{AttemptConsumed: true}
	if err := m.checkpointEncryptionRotation(ctx, rc, op, cp, "Rewrapping the keyring before rotating supported engine keys"); err != nil {
		return result, errors.New("encryption rotation could not persist its attempt-consumed checkpoint")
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
		cp.KeyVersion, cp.Rewrapped = keyVersion, rewrapped+1
		message := fmt.Sprintf("KMS keyring rewrapped under key version %d (%d entries committed); engine-key rotation pending", keyVersion, cp.Rewrapped)
		previousCheckpoint := op.Checkpoint
		if err := prepareEncryptionRotationCheckpoint(rc, op, cp, message); err != nil {
			return result, errors.New("encryption rotation could not prepare its rewrap progress")
		}
		if err := m.opts.Store.RewrapKeyringEntryAndOperation(ctx, entry, wrapped, key, rc.Clock.Now(), op, c); err != nil {
			// Completion may still persist the failure; never publish progress
			// for the keyring write that this transaction rolled back.
			op.Checkpoint = previousCheckpoint
			return result, errors.New("encryption rotation could not persist the rewrapped key and progress")
		}
		rewrapped++
	}
	// No credential survives this attempt or appears in an operation checkpoint.
	if rotator, ok := p.(engine.EncryptionRotator); ok {
		rotationContext := *rc
		rotationContext.RotationProgress = func(ctx context.Context, member string) error {
			cp.MembersDone = append(cp.MembersDone, member)
			message := fmt.Sprintf("KMS keyring rewrapped under key version %d (%d entries committed); engine-key rotation completed on members: %s", keyVersion, rewrapped, strings.Join(cp.MembersDone, ", "))
			if err := m.checkpointEncryptionRotation(ctx, rc, op, cp, message); err != nil {
				return errors.New("encryption rotation could not persist completed member progress")
			}
			return nil
		}
		if err := rotator.RotateEngineKeys(ctx, &rotationContext); err != nil {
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
