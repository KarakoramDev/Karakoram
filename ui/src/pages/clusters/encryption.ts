// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import type { Schemas } from '@/api/client';

/** Exact acknowledgement text required next to the create-time checkbox (ADR 0071). */
export const DATA_LOSS_WARNING = 'Losing the KMS key or access to the KMS makes all data of this cluster, including every backup, permanently unrecoverable.';

export const THREAT_MODEL_NOTE = 'Protects data at rest only: volumes, platform snapshots, detached disks, copied data directories and backup objects. It does not protect a running member, the control plane together with a stored KMS credential (automatic mode) or against a malicious KMS operator.';

export const IMMUTABLE_NOTE = 'Encryption cannot be enabled, disabled or moved to another KMS provider after the cluster is created; migrate with a logical copy into a new cluster instead.';

export type EncryptionMode = Schemas['ClusterEncryptionInput']['mode'];
export type EncryptionChoice = 'off' | EncryptionMode;

/** Wizard draft; the credential is write-only and never enters the spec, caches or the URL. */
export interface EncryptionDraft {
  mode: EncryptionChoice;
  kms: string;
  acknowledged: boolean;
  credential: string;
}

export const EMPTY_ENCRYPTION: EncryptionDraft = { mode: 'off', kms: '', acknowledged: false, credential: '' };

export const ENCRYPTION_MODES: Array<{ value: EncryptionChoice; title: string; description: string }> = [
  { value: 'off', title: 'Off', description: 'Karakoram does not enable encryption for database files or backups.' },
  { value: 'automatic', title: 'Automatic', description: 'Members unlock unattended with the KMS credential stored in the control plane.' },
  { value: 'manual', title: 'Manual', description: 'An agent/container restart leaves the member Locked until human unlock. Database-only restarts under its running unlocked agent stay unlocked.' },
];

/** One-time credentials are excluded from the server's durable request identity. */
export function encryptionIntentChanged(previous: EncryptionDraft, next: EncryptionDraft): boolean {
  return previous.mode !== next.mode || previous.kms !== next.kms || previous.acknowledged !== next.acknowledged;
}

/** Use the selected catalog version, never a client-maintained version allowlist. */
export function encryptionSupported(version: Schemas['ProviderVersion'] | undefined): boolean {
  return version?.encryption === true;
}

export function encryptionErrors(draft: EncryptionDraft, providers: readonly string[]): string[] {
  if (draft.mode === 'off') return [];
  const errors: string[] = [];
  if (!draft.kms) errors.push('Encryption: choose a KMS provider.');
  else if (!providers.includes(draft.kms)) errors.push(`Encryption: KMS provider ${draft.kms} is not available in this namespace.`);
  if (draft.mode === 'manual' && !draft.credential) errors.push('Encryption: enter the one-time KMS credential for the create-time key check.');
  if (!draft.acknowledged) errors.push('Encryption: acknowledge that losing the KMS key makes the data unrecoverable.');
  return errors;
}

/** Request field for the chosen draft; absent when encryption is off. */
export function wireEncryption(draft: EncryptionDraft): Schemas['ClusterEncryptionInput'] | undefined {
  if (draft.mode === 'off') return undefined;
  return {
    mode: draft.mode,
    kms: draft.kms,
    acknowledgeDataLoss: true,
    ...(draft.mode === 'manual' && draft.credential ? { credential: draft.credential } : {}),
  };
}

/** Drop a draft that the engine or version no longer accepts; keep the untouched default cheap. */
export function clearUnsupportedEncryption(draft: EncryptionDraft, supported: boolean): EncryptionDraft {
  return supported || draft.mode === 'off' ? draft : EMPTY_ENCRYPTION;
}

/** A clone of an encrypted cluster must keep its KMS provider; mode stays the operator's choice. */
export function encryptionDraftFromSource(source: Schemas['ClusterEncryption'] | undefined): EncryptionDraft {
  if (!source) return EMPTY_ENCRYPTION;
  return { ...EMPTY_ENCRYPTION, mode: source.mode, kms: source.kms };
}

export function encryptionSummary(draft: EncryptionDraft): string {
  if (draft.mode === 'off') return 'off';
  return `${draft.mode}${draft.kms ? ` · KMS ${draft.kms}` : ''}`;
}

export type EncryptionState = Schemas['ClusterEncryptionStatus']['state'];

export function encryptionStateTone(state: EncryptionState | undefined): 'ok' | 'warn' | 'danger' | 'neutral' {
  switch (state) {
    case 'Unlocked':
      return 'ok';
    case 'PartiallyLocked':
      return 'warn';
    case 'Locked':
    case 'KMSUnreachable':
      return 'danger';
    default:
      return 'neutral';
  }
}

/** Members that need an unlock: the status list first, else members whose agent reports a locked state. */
export function lockedMembers(cluster: Pick<Schemas['Cluster'], 'status'>): string[] {
  const listed = cluster.status.encryption?.lockedMembers;
  if (listed?.length) return listed;
  return cluster.status.members.filter((m) => m.agent?.encryption === 'Locked' || m.agent?.encryption === 'KeyMismatch').map((m) => m.name);
}

/** Message of the create-time same-platform warning, when the control plane raised it. */
export function platformReachabilityWarning(conditions: readonly Schemas['Condition'][]): string | undefined {
  const condition = conditions.find((c) => c.type === 'EncryptionKeyReachableFromPlatform' && c.status === 'True');
  return condition ? condition.message || 'The KMS credential, and therefore the key, is reachable from the platform that hosts this cluster.' : undefined;
}

export const UNLOCK_TTL = { min: 60, max: 3600, default: 600 } as const;

export function unlockTtlError(seconds: number): string | undefined {
  if (!Number.isInteger(seconds) || seconds < UNLOCK_TTL.min || seconds > UNLOCK_TTL.max) return `Use a whole number of seconds from ${UNLOCK_TTL.min} to ${UNLOCK_TTL.max}.`;
}

export function keyIdentityLabel(key: Schemas['KMSKeyIdentity'] | undefined): string | undefined {
  if (!key) return undefined;
  return `${key.name} v${key.version}`;
}
