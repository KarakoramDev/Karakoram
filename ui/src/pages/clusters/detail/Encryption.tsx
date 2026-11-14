// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { useState } from 'react';
import { Link } from 'react-router-dom';
import { useQueryClient } from '@tanstack/react-query';
import { api, unwrap, type Schemas } from '@/api/client';
import { keys } from '@/api/keys';
import { idempotencyHeaders, useIdempotencyKey } from '@/api/idempotency';
import { Button } from '@/components/ui/Button';
import { Dialog } from '@/components/ui/Dialog';
import { TextField } from '@/components/ui/Field';
import { Badge, Callout, Card, KV, Time } from '@/components/ui/Primitives';
import { useToast } from '@/components/ui/Toast';
import { OperationNotice } from '@/components/OperationNotice';
import { useLocalRequest } from '../use-local-request';
import { DATA_LOSS_WARNING, IMMUTABLE_NOTE, THREAT_MODEL_NOTE, UNLOCK_TTL, encryptionStateTone, lockedMembers, platformReachabilityWarning, unlockTtlError } from '../encryption';
import { useClusterContext, type ClusterContext } from './ClusterDetail';
import { useSubmissionKey } from './use-submission-key';

/** These warnings stay visible on every detail tab, not just the encryption panel. */
export function EncryptionBanners({ context }: { context: ClusterContext }) {
  const { cluster, can } = context;
  const [unlock, setUnlock] = useState(false);
  if (!cluster.spec.encryption) return null;
  const locked = lockedMembers(cluster);
  const state = cluster.status.encryption?.state;
  const needsUnlock = locked.length > 0 || state === 'Locked' || state === 'PartiallyLocked';
  const platformWarning = platformReachabilityWarning(cluster.status.conditions);
  return <>
    {needsUnlock ? <Callout tone="danger" title="Locked — database members cannot start">
      <div className="stack">
        <p className="small">{locked.length ? <>Waiting for a KMS unlock: <span className="mono">{locked.join(', ')}</span>.</> : 'Waiting for a KMS unlock.'} The agent remains available, but these database processes are stopped. An unlock request grants short-lived, single-use delegations; it is not confirmation that members are healthy.</p>
        {can('unlock') ? <div><Button variant="primary" onClick={() => setUnlock(true)}>Unlock…</Button></div> : <p className="small">Ask an operator with <code>clusters:unlock</code> permission to unlock the members.</p>}
      </div>
    </Callout> : null}
    <Callout tone="warn" title="Encryption at rest — keep KMS access safe">{DATA_LOSS_WARNING}</Callout>
    {platformWarning ? <Callout tone="warn" title="KMS key reachable from this platform">{platformWarning}</Callout> : null}
    {unlock && can('unlock') ? <UnlockDialog context={context} onClose={() => setUnlock(false)} /> : null}
  </>;
}

export function EncryptionPanel() {
  const context = useClusterContext();
  const { cluster, namespace, can } = context;
  const [rotate, setRotate] = useState(false);
  const spec = cluster.spec.encryption;
  if (!spec) return null;
  const status = cluster.status.encryption;
  const locked = lockedMembers(cluster);
  const rotation = status?.lastRotation;
  return <Card title="Encryption at rest" actions={can('update') ? <Button size="sm" onClick={() => setRotate(true)} disabled={cluster.status.phase === 'Deleting' || cluster.status.phase === 'Suspended'}>Rotate keys…</Button> : null}>
    <div className="stack" style={{ gap: 16 }}>
      <KV items={[
        ['Mode', spec.mode],
        ['KMS provider', <Link to={`/settings/kms-providers?namespace=${encodeURIComponent(namespace)}`} className="mono">{spec.kms}</Link>],
        ['State', <Badge tone={encryptionStateTone(status?.state)}>{status?.state ?? 'Not observed'}</Badge>],
        ['Locked members', locked.length ? <span className="mono">{locked.join(', ')}</span> : status ? 'none' : 'not yet observed'],
        ['Last rotation', rotation ? <div><Badge plain>{rotation.phase}</Badge> · <Time iso={rotation.at} /> · <Link to={`/operations/${encodeURIComponent(rotation.operationId)}`}>View operation</Link>{rotation.message ? <p className="small muted">{rotation.message}</p> : null}</div> : 'not rotated'],
      ]} />
      <div>
        <h4 className="small" style={{ marginBottom: 8 }}>Keyring</h4>
        {status?.keys.length ? <div className="table-wrap"><table className="table">
          <thead><tr><th>Entry</th><th>KMS key</th><th>Version</th><th>Key check value (KCV)</th><th>Origin</th><th>Status</th></tr></thead>
          <tbody>{status.keys.map((key) => <tr key={key.id}>
            <td className="mono xs">{key.id}</td>
            <td className="mono small">{key.kmsKey.name}</td>
            <td className="mono">v{key.kmsKey.version}</td>
            <td className="mono">{key.kcv}</td>
            <td className="small">{key.imported ? 'Imported' : 'Own'}</td>
            <td><Badge plain tone={key.active ? 'ok' : 'neutral'}>{key.active ? 'Active' : 'Retained'}</Badge></td>
          </tr>)}</tbody>
        </table></div> : <p className="small muted">Key identities and check values have not been reported yet.</p>}
        <p className="xs faint" style={{ marginTop: 8 }}>KCV identifies the cluster root key without exposing it. Imported entries unlock data restored from another cluster; retained entries remain necessary for older backups.</p>
      </div>
      <p className="small muted">{spec.mode === 'manual' ? 'An agent/container restart leaves the member Locked until a human supplies a one-time KMS credential. Database-only restarts under the running unlocked agent stay unlocked. Rolling agent/container maintenance waits for human unlock.' : 'Members unlock unattended with the KMS credential stored sealed in the control plane.'} {IMMUTABLE_NOTE}</p>
      <p className="small muted">{THREAT_MODEL_NOTE}</p>
      <p className="xs faint">Known limits: PostgreSQL system catalogs and executor spill files, engine logs and some backup metadata can remain plaintext. Encryption does not encrypt RAM.</p>
    </div>
    {rotate && can('update') ? <RotateDialog context={context} onClose={() => setRotate(false)} /> : null}
  </Card>;
}

function UnlockDialog({ context, onClose }: { context: ClusterContext; onClose: () => void }) {
  const { namespace, name } = context;
  const queryClient = useQueryClient();
  const [credential, setCredential] = useState('');
  const [ttl, setTtl] = useState('');
  const [result, setResult] = useState<Schemas['ClusterUnlockResponse'] | null>(null);
  const seconds = ttl === '' ? undefined : Number(ttl);
  const submission = useSubmissionKey(JSON.stringify({ namespace, name, ttlSeconds: seconds ?? UNLOCK_TTL.default }));
  const ttlError = seconds === undefined ? undefined : unlockTtlError(seconds);
  const unlock = useLocalRequest({
    request: (body: Schemas['ClusterUnlockRequest']) => unwrap(api.POST('/clusters/{cluster}/unlock', { headers: idempotencyHeaders(submission.key), params: { path: { cluster: name }, query: { namespace } }, body })),
    onSuccess: (response) => { setResult(response); submission.reset(); void queryClient.invalidateQueries({ queryKey: keys.cluster(namespace, name) }); },
    onSettled: () => setCredential(''),
  });
  const close = () => { setCredential(''); setResult(null); submission.reset(); onClose(); };
  const submit = () => {
    if (!credential || ttlError) return false;
    const body = { credential, ttlSeconds: seconds ?? UNLOCK_TTL.default };
    setCredential('');
    return unlock.run(body);
  };
  return <Dialog open onClose={close} title={result ? 'Unlock delegations issued' : `Unlock ${name}`} busy={unlock.isPending} error={unlock.error} onSubmit={result ? undefined : submit} footer={result ? <Button onClick={close}>Close</Button> : <><Button onClick={close} disabled={unlock.isPending}>Cancel</Button><Button type="submit" variant="primary" disabled={!credential || Boolean(ttlError)} loading={unlock.isPending}>Unlock members</Button></>}>
    {result ? <div className="stack">
      <Callout tone="ok">Single-use delegations are available for members to collect. Watch the encryption state for successful unlock; the request alone does not mean the members are running.</Callout>
      <KV items={[
        ['Members', result.members.length ? <span className="mono">{result.members.join(', ')}</span> : 'No members were included'],
        ['Expires', <Time iso={result.expiresAt} exact />],
      ]} />
      <p className="small muted">If a delegation expires before a member collects it, issue another unlock request. The KMS credential has been discarded.</p>
    </div> : <>
      <p className="small">The credential is used once to issue short-lived, single-use delegations. It is never persisted. Members must be able to reach the KMS and must collect their delegations before expiry.</p>
      <TextField label="One-time KMS credential" type="password" required autoComplete="off" autoFocus value={credential} onChange={(e) => { setCredential(e.target.value); unlock.reset(); }} hint="Vault token or AppRole SecretID. Re-enter it after a failed request; credential-only retries retain the same operation identity." />
      <TextField label="Delegation validity (seconds, optional)" type="number" min={UNLOCK_TTL.min} max={UNLOCK_TTL.max} step={1} value={ttl} placeholder={String(UNLOCK_TTL.default)} onChange={(e) => { setTtl(e.target.value); unlock.reset(); }} error={ttlError} hint="Leave empty for 600 seconds; allowed range 60–3600. This is the time to collect the delegation, not a session lifetime." />
    </>}
  </Dialog>;
}

function RotateDialog({ context, onClose }: { context: ClusterContext; onClose: () => void }) {
  const { cluster, namespace, name } = context;
  const queryClient = useQueryClient();
  const toast = useToast();
  const submission = useIdempotencyKey();
  const [credential, setCredential] = useState('');
  const manual = cluster.spec.encryption?.mode === 'manual';
  const rotate = useLocalRequest({
    request: (body: Schemas['ClusterEncryptionRotateRequest']) => unwrap(api.POST('/clusters/{cluster}/encryption/rotate', { headers: idempotencyHeaders(submission.key), params: { path: { cluster: name }, query: { namespace } }, body })),
    onSuccess: (op) => { submission.reset(); toast.success(<OperationNotice operationId={op.id}>Encryption key rotation queued.</OperationNotice>); void queryClient.invalidateQueries({ queryKey: keys.cluster(namespace, name) }); onClose(); },
    onSettled: () => setCredential(''),
  });
  const close = () => { setCredential(''); submission.reset(); onClose(); };
  const submit = () => {
    if (manual && !credential) return false;
    const body = manual ? { credential } : {};
    setCredential('');
    return rotate.run(body);
  };
  return <Dialog open onClose={close} title="Rotate encryption keys" busy={rotate.isPending} error={rotate.error} onSubmit={submit} footer={<><Button onClick={close} disabled={rotate.isPending}>Cancel</Button><Button type="submit" variant="primary" disabled={manual && !credential} loading={rotate.isPending}>Rotate keys</Button></>}>
    <p className="small">Rewrap the keyring under the newest KMS key version. PostgreSQL and MySQL/PXC engine master keys rotate online. The cluster root key itself is not replaced; existing backups retain their keyring entries.</p>
    {manual ? <TextField label="One-time KMS credential" type="password" required autoComplete="off" autoFocus value={credential} onChange={(e) => { setCredential(e.target.value); rotate.reset(); }} hint="Used once and never persisted. Re-enter it after a failed request; credential-only retries retain the same operation identity." /> : <p className="small muted">Automatic mode uses the provider's stored credential.</p>}
    <Callout tone="warn">{DATA_LOSS_WARNING}</Callout>
  </Dialog>;
}
