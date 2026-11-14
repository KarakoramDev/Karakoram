// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { Schemas } from '@/api/client';
import {
  DATA_LOSS_WARNING,
  EMPTY_ENCRYPTION,
  clearUnsupportedEncryption,
  encryptionDraftFromSource,
  encryptionErrors,
  encryptionIntentChanged,
  encryptionStateTone,
  encryptionSummary,
  encryptionSupported,
  keyIdentityLabel,
  lockedMembers,
  platformReachabilityWarning,
  unlockTtlError,
  wireEncryption,
} from './encryption.ts';
import { resetEditedAttempt } from './wizard/state.ts';

test('the acknowledgement text is the exact sentence from the design record', () => {
  assert.equal(DATA_LOSS_WARNING, 'Losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable.');
});

test('encryption availability follows the selected catalog version flag only', () => {
  const version = { version: '17', major: '17', default: false, status: 'supported' as const, encryption: false };
  assert.equal(encryptionSupported(undefined), false);
  assert.equal(encryptionSupported(version), false);
  assert.equal(encryptionSupported({ ...version, version: '16', encryption: true }), true);
  assert.equal(encryptionSupported({ ...version, version: 'future-release', encryption: true }), true);
});

test('lost create response retains its attempt across credential discard and refresh', () => {
  const submitted = { current: true };
  let key = 'submitted-create-key';
  let draft = { ...EMPTY_ENCRYPTION, mode: 'manual' as const, kms: 'transit', acknowledged: true, credential: 'first-input' };
  for (const credential of ['', 'refreshed-input', '', 'another-input']) {
    const next = { ...draft, credential };
    if (encryptionIntentChanged(draft, next) && resetEditedAttempt(submitted, false)) key = 'new-key';
    draft = next;
    assert.equal(key, 'submitted-create-key');
    assert.equal(submitted.current, true);
  }
  for (const next of [{ ...draft, mode: 'automatic' as const }, { ...draft, kms: 'other' }, { ...draft, acknowledged: false }]) {
    assert.equal(encryptionIntentChanged(draft, next), true);
  }
  assert.equal(resetEditedAttempt(submitted, false), true);
  assert.equal(submitted.current, false);
});

test('an enabled draft needs a namespace provider, the acknowledgement and a manual credential', () => {
  assert.deepEqual(encryptionErrors(EMPTY_ENCRYPTION, []), []);
  const automatic = { mode: 'automatic' as const, kms: '', acknowledged: false, credential: '' };
  assert.deepEqual(encryptionErrors(automatic, ['vault-prod']), ['Encryption: choose a KMS provider.', 'Encryption: acknowledge that losing the KMS key makes the data unrecoverable.']);
  assert.deepEqual(encryptionErrors({ ...automatic, kms: 'other', acknowledged: true }, ['vault-prod']), ['Encryption: KMS provider other is not available in this namespace.']);
  assert.deepEqual(encryptionErrors({ ...automatic, kms: 'vault-prod', acknowledged: true }, ['vault-prod']), []);
  const manual = { ...automatic, mode: 'manual' as const, kms: 'vault-prod', acknowledged: true };
  assert.deepEqual(encryptionErrors(manual, ['vault-prod']), ['Encryption: enter the one-time KMS credential for the create-time key check.']);
  assert.deepEqual(encryptionErrors({ ...manual, credential: 's.token' }, ['vault-prod']), []);
});

test('the wire field carries the credential only in manual mode and never when off', () => {
  assert.equal(wireEncryption(EMPTY_ENCRYPTION), undefined);
  assert.deepEqual(wireEncryption({ mode: 'automatic', kms: 'vault-prod', acknowledged: true, credential: 'ignored' }), { mode: 'automatic', kms: 'vault-prod', acknowledgeDataLoss: true });
  assert.deepEqual(wireEncryption({ mode: 'manual', kms: 'vault-prod', acknowledged: true, credential: 's.token' }), { mode: 'manual', kms: 'vault-prod', acknowledgeDataLoss: true, credential: 's.token' });
});

test('switching to an unsupported engine or version drops the draft, and clones keep the source provider', () => {
  const draft = { mode: 'manual' as const, kms: 'vault-prod', acknowledged: true, credential: 's.token' };
  assert.equal(clearUnsupportedEncryption(draft, true), draft);
  assert.equal(clearUnsupportedEncryption(draft, false), EMPTY_ENCRYPTION);
  assert.equal(clearUnsupportedEncryption(EMPTY_ENCRYPTION, false), EMPTY_ENCRYPTION);
  assert.equal(encryptionDraftFromSource(undefined), EMPTY_ENCRYPTION);
  assert.deepEqual(encryptionDraftFromSource({ mode: 'automatic', kms: 'vault-prod', acknowledgeDataLoss: true, uid: 'u', acknowledgedBy: 'a', acknowledgedAt: '2026-01-01T00:00:00Z' }), { mode: 'automatic', kms: 'vault-prod', acknowledged: false, credential: '' });
  assert.equal(encryptionSummary(EMPTY_ENCRYPTION), 'off');
  assert.equal(encryptionSummary({ ...draft, mode: 'automatic' }), 'automatic · KMS vault-prod');
});

const member = (name: string, encryption?: Schemas['AgentStatus']['encryption']): Schemas['Member'] => ({ name, set: 'rs0', role: 'primary', state: 'PRIMARY', health: true, agent: { connected: true, encryption } });

test('locked members come from the status block, falling back to agent observations', () => {
  const status = { phase: 'Ready', members: [member('a', 'Unlocked'), member('b', 'Locked'), member('c', 'KeyMismatch')], conditions: [] } as unknown as Schemas['ClusterStatus'];
  assert.deepEqual(lockedMembers({ status }), ['b', 'c']);
  assert.deepEqual(lockedMembers({ status: { ...status, encryption: { mode: 'manual', kms: 'k', state: 'PartiallyLocked', keys: [], lockedMembers: ['b'] } } }), ['b']);
  assert.deepEqual(lockedMembers({ status: { ...status, members: [member('a', 'Unlocked')] } }), []);
});

test('state tones, platform warning, unlock TTL bounds and key identity labels', () => {
  assert.equal(encryptionStateTone('Unlocked'), 'ok');
  assert.equal(encryptionStateTone('PartiallyLocked'), 'warn');
  assert.equal(encryptionStateTone('Locked'), 'danger');
  assert.equal(encryptionStateTone('KMSUnreachable'), 'danger');
  assert.equal(encryptionStateTone(undefined), 'neutral');
  const at = '2026-01-01T00:00:00Z';
  assert.equal(platformReachabilityWarning([{ type: 'EncryptionKeyReachableFromPlatform', status: 'True', reason: 'SamePlatform', message: 'Control plane and cluster share a platform.', lastTransitionTime: at }]), 'Control plane and cluster share a platform.');
  assert.equal(platformReachabilityWarning([{ type: 'EncryptionKeyReachableFromPlatform', status: 'False', reason: 'Separate', message: '', lastTransitionTime: at }]), undefined);
  assert.equal(platformReachabilityWarning([]), undefined);
  assert.equal(unlockTtlError(600), undefined);
  assert.equal(unlockTtlError(60), undefined);
  assert.equal(unlockTtlError(3600), undefined);
  assert.match(unlockTtlError(59)!, /60 to 3600/);
  assert.match(unlockTtlError(3601)!, /60 to 3600/);
  assert.match(unlockTtlError(600.5)!, /whole number/);
  assert.equal(keyIdentityLabel({ name: 'karakoram', version: 3, rotatable: true }), 'karakoram v3');
  assert.equal(keyIdentityLabel(undefined), undefined);
});
