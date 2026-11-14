// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { Link } from 'react-router-dom';
import type { Schemas } from '@/api/client';
import { Checkbox, ChoiceGroup, SelectField, TextField } from '@/components/ui/Field';
import { Callout, Card, ErrorBlock, Loading } from '@/components/ui/Primitives';
import { DATA_LOSS_WARNING, ENCRYPTION_MODES, IMMUTABLE_NOTE, THREAT_MODEL_NOTE, type EncryptionDraft } from '../encryption';

export function EncryptionSection({ value, onChange, namespace, providers, pending, error, retry, showErrors }: {
  value: EncryptionDraft;
  onChange: (value: EncryptionDraft) => void;
  namespace: string;
  providers: Schemas['KMSProvider'][];
  pending: boolean;
  error: unknown;
  retry: () => void;
  showErrors: boolean;
}) {
  const enabled = value.mode !== 'off';
  const selected = providers.find((p) => p.name === value.kms);
  return <Card title="Encryption at rest">
    <div className="stack" style={{ gap: 16 }}>
      <ChoiceGroup name="encryption-mode" legend="Mode" value={value.mode} options={ENCRYPTION_MODES} onChange={(mode) => onChange({ ...value, mode, acknowledged: false, credential: '' })} />
      {enabled ? <>
        {pending ? <Loading label="Loading KMS providers…" /> : error ? <ErrorBlock error={error} retry={retry} /> : !providers.length ? <Callout tone="warn">No KMS providers in namespace <span className="mono">{namespace}</span>. <Link to={`/settings/kms-providers?namespace=${encodeURIComponent(namespace)}`}>Add a KMS provider</Link> before creating an encrypted cluster.</Callout> : null}
        <SelectField label="KMS provider" required value={value.kms} onChange={(e) => onChange({ ...value, kms: e.target.value, credential: '', acknowledged: false })} disabled={pending || Boolean(error)} hint="Only providers in the cluster namespace are available. The KMS must be reachable from every member." error={showErrors && !selected ? 'Choose a KMS provider in this namespace.' : undefined}>
          <option value="">Choose…</option>
          {providers.map((p) => <option key={p.name} value={p.name}>{p.name}{p.description ? ` — ${p.description}` : ''}</option>)}
        </SelectField>
        {value.mode === 'automatic' ? <Callout tone="warn" title="Unattended unlock">
          The control plane stores a sealed KMS credential. If it runs on the same platform as this cluster, that platform can reach the credential and therefore the key.
          {selected && !selected.credentialConfigured ? <> This provider has no stored credential; configure one in <Link to={`/settings/kms-providers?namespace=${encodeURIComponent(namespace)}`}>KMS providers</Link> before using automatic mode.</> : null}
        </Callout> : <>
          <TextField label="One-time KMS credential" type="password" required autoComplete="off" value={value.credential} onChange={(e) => onChange({ ...value, credential: e.target.value })} hint="Vault token or AppRole SecretID for the create-time wrap/unwrap check. Used once and never persisted. Re-enter it after a failed create." error={showErrors && !value.credential ? 'Enter the one-time KMS credential.' : undefined} />
          <Callout tone="info">Every agent/container restart leaves that member Locked until a human unlocks it. Database-only restarts under the running unlocked agent stay unlocked. Rolling agent/container maintenance waits for human unlock.</Callout>
        </>}
        <Callout tone="warn" title="Permanent data-loss risk">
          <Checkbox label={DATA_LOSS_WARNING} required checked={value.acknowledged} onChange={(e) => onChange({ ...value, acknowledged: e.target.checked })} />
        </Callout>
        <p className="small muted">Creation is refused until the KMS wrap/unwrap check succeeds. The verified key identity and key check value (KCV) appear in the encryption panel after creation. Every backup and PITR archive is encrypted.</p>
      </> : null}
      <Callout tone="info">{IMMUTABLE_NOTE}</Callout>
      <p className="small muted">{THREAT_MODEL_NOTE}</p>
    </div>
  </Card>;
}
