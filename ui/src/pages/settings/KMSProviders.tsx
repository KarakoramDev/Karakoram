// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { useState } from 'react';
import { useMutation, useQueryClient } from '@tanstack/react-query';
import { api, unwrap, type Schemas } from '@/api/client';
import { useKMSProviders, useNamespaceOptions } from '@/api/hooks';
import { keys } from '@/api/keys';
import { idempotencyHeaders, useIdempotencyKey } from '@/api/idempotency';
import { useAuth } from '@/auth/session';
import { DEFAULT_NAMESPACE, clusterObject } from '@/auth/permissions';
import { spansNamespaces, useNamespace } from '@/namespaces/useNamespace';
import { Button } from '@/components/ui/Button';
import { ConfirmDialog, Dialog } from '@/components/ui/Dialog';
import { SelectField, TextAreaField, TextField } from '@/components/ui/Field';
import { Badge, Callout, Card, ErrorBlock, KV, Loading, Menu, MenuItem, Time } from '@/components/ui/Primitives';
import { useToast } from '@/components/ui/Toast';
import { useLocalRequest } from '../clusters/use-local-request';
import { keyIdentityLabel } from '../clusters/encryption';
import { kmsDeleteReason, vaultConfig, vaultForm, vaultFormErrors } from './kms-form';

type Provider = Schemas['KMSProvider'];

export function KMSProvidersPage() {
  const auth = useAuth();
  const toast = useToast();
  const queryClient = useQueryClient();
  const { namespace } = useNamespace();
  const providers = useKMSProviders(namespace);
  const namespaces = useNamespaceOptions();
  const showNamespace = !namespace && spansNamespaces(providers.data?.items ?? []);
  const [dialog, setDialog] = useState<null | { kind: 'create' } | { kind: 'edit' | 'verify'; provider: Provider }>(null);
  const [del, setDel] = useState<Provider | null>(null);
  const remove = useMutation({
    mutationFn: (p: Provider) => unwrap(api.DELETE('/kms-providers/{kms}', { params: { path: { kms: p.name }, query: { namespace: p.namespace } } })),
    onSuccess: () => { toast.success('KMS provider deleted.'); setDel(null); void queryClient.invalidateQueries({ queryKey: keys.kmsProviders }); },
  });
  return <>
    <Card title={namespace ? `KMS providers in ${namespace}` : 'KMS providers'} flush actions={auth.can('kms-providers', 'create') ? <Button size="sm" variant="primary" onClick={() => setDialog({ kind: 'create' })}>+ Add KMS provider</Button> : null}>
      {providers.isPending ? <Loading /> : providers.error ? <div className="card-body"><ErrorBlock error={providers.error} retry={() => providers.refetch()} /></div> : !providers.data.items.length ? <div className="table-empty">No KMS providers yet. Register a HashiCorp Vault or OpenBao Transit key to encrypt new clusters.</div> : <div className="table-wrap"><table className="table">
        <thead><tr><th>Name</th>{showNamespace ? <th>Namespace</th> : null}<th>KMS / Transit key</th><th>Credential</th><th>Verification</th><th>Used by</th><th>Updated</th><th className="actions" /></tr></thead>
        <tbody>{providers.data.items.map((p) => {
          const object = clusterObject(p.namespace, p.name);
          const used = kmsDeleteReason(p);
          return <tr key={object}>
            <td className="mono">{p.name}{p.description ? <div className="xs faint">{p.description}</div> : null}</td>
            {showNamespace ? <td className="mono small">{p.namespace}</td> : null}
            <td className="mono small">{String(p.config.address ?? '—')}<div className="xs faint">{String(p.config.transitMount ?? 'transit')}/{String(p.config.keyName ?? '—')}</div></td>
            <td className="small"><Badge plain tone={p.credentialConfigured ? 'neutral' : 'warn'}>{p.credentialConfigured ? 'configured' : 'not configured'}</Badge></td>
            <td className="small">
              {p.verifyError ? <Badge tone="danger">Last check failed</Badge> : p.verifiedAt ? <Badge tone="ok">Last check passed</Badge> : <Badge plain>Not checked</Badge>}
              {p.key ? <div className="mono xs" style={{ marginTop: 4 }}>{keyIdentityLabel(p.key)}{p.key.minDecryptVersion !== undefined ? ` · decrypt ≥ v${p.key.minDecryptVersion}` : ''}</div> : null}
              {p.verifyError ? <div className="xs" role="alert">{p.verifyError}</div> : null}
              {p.verifiedAt ? <div className="xs faint">Checked <Time iso={p.verifiedAt} /></div> : null}
            </td>
            <td className="small">{p.usedBy.length ? <div title={used}>{p.usedBy.map((cluster) => <div key={cluster} className="mono xs">{cluster}</div>)}<div className="xs faint">Deletion blocked while in use.</div></div> : <span className="faint">none</span>}</td>
            <td className="small"><Time iso={p.updatedAt} /></td>
            <td className="actions"><Menu>
              <MenuItem onClick={() => setDialog({ kind: 'verify', provider: p })} disabled={!auth.can('kms-providers', 'update', object)}>Verify access…</MenuItem>
              <MenuItem onClick={() => setDialog({ kind: 'edit', provider: p })} disabled={!auth.can('kms-providers', 'update', object)}>Edit…</MenuItem>
              <MenuItem danger onClick={() => { remove.reset(); setDel(p); }} disabled={!auth.can('kms-providers', 'delete', object) || Boolean(used)} title={used}>Delete…</MenuItem>
            </Menu></td>
          </tr>;
        })}</tbody>
      </table></div>}
    </Card>
    <Callout tone="info">Providers belong to one namespace. Credentials are write-only; the browser shows only whether a credential is configured. Leave the credential empty for a manual-only provider. Use <strong>Verify access</strong> to check the public key identity with a stored or one-time credential.</Callout>
    {dialog?.kind === 'verify' ? <VerifyDialog provider={dialog.provider} onClose={() => setDialog(null)} /> : dialog ? <ProviderDialog existing={dialog.kind === 'edit' ? dialog.provider : undefined} namespaces={namespaces} defaultNamespace={namespace} onClose={() => setDialog(null)} /> : null}
    <ConfirmDialog open={del !== null} onClose={() => { setDel(null); remove.reset(); }} onConfirm={() => del && !kmsDeleteReason(del) ? remove.mutateAsync(del) : false} title={`Delete KMS provider ${del?.name ?? ''}`} confirmLabel="Delete" danger busy={remove.isPending} error={remove.error}>
      <p className="small">Only unused providers can be deleted. The server refuses deletion while a cluster or retained keyring references this provider. This does not delete the external KMS key.</p>
    </ConfirmDialog>
  </>;
}

function ProviderDialog({ existing, namespaces, defaultNamespace, onClose }: { existing?: Provider; namespaces: string[]; defaultNamespace?: string; onClose: () => void }) {
  const auth = useAuth();
  const toast = useToast();
  const queryClient = useQueryClient();
  const submission = useIdempotencyKey();
  const [namespace, setNamespace] = useState(existing?.namespace || defaultNamespace || (namespaces.length === 1 ? namespaces[0]! : ''));
  const [name, setName] = useState(existing?.name ?? '');
  const [description, setDescription] = useState(existing?.description ?? '');
  const [form, setForm] = useState(() => vaultForm(existing?.config));
  const [credential, setCredential] = useState('');
  const configLocked = Boolean(existing?.usedBy.length);
  const errors = configLocked ? [] : vaultFormErrors(form);
  const valid = namespace && (existing || /^[a-z][a-z0-9-]{1,62}$/.test(name)) && errors.length === 0 && auth.can('kms-providers', existing ? 'update' : 'create', clusterObject(namespace, name));
  const save = useLocalRequest({
    request: (body: Schemas['KMSProviderInput']) => existing
      ? unwrap(api.PUT('/kms-providers/{kms}', { headers: idempotencyHeaders(submission.key), params: { path: { kms: existing.name }, query: { namespace } }, body: { config: body.config, description: body.description, credential: body.credential } }))
      : unwrap(api.POST('/kms-providers', { headers: idempotencyHeaders(submission.key), params: { query: { namespace } }, body })),
    onSuccess: () => { submission.reset(); toast.success(existing ? 'KMS provider updated.' : 'KMS provider created. Run Verify access to check the key.'); void queryClient.invalidateQueries({ queryKey: keys.kmsProviders }); onClose(); },
    onSettled: () => setCredential(''),
  });
  const edit = () => { submission.reset(); save.reset(); };
  const update = (patch: Partial<typeof form>) => { edit(); setForm((f) => ({ ...f, ...patch })); };
  const close = () => { setCredential(''); submission.reset(); onClose(); };
  const submit = () => {
    if (!valid) return false;
    const body: Schemas['KMSProviderInput'] = { name, type: 'vault', config: configLocked && existing ? existing.config : vaultConfig(form), description, ...(credential ? { credential } : {}) };
    setCredential('');
    return save.run(body);
  };
  return <Dialog open wide onClose={close} title={existing ? `Edit ${existing.name}` : 'Add KMS provider'} busy={save.isPending} error={save.error} onSubmit={submit} footer={<><Button onClick={close} disabled={save.isPending}>Cancel</Button><Button type="submit" variant="primary" disabled={!valid} loading={save.isPending}>{existing ? 'Save' : 'Create'}</Button></>}>
    {!existing && namespaces.length !== 1 ? <SelectField label="Namespace" required value={namespace} onChange={(e) => { edit(); setNamespace(e.target.value); }} hint="Only clusters in this namespace can use this provider."><option value="">Choose…</option>{namespaces.map((n) => <option key={n} value={n}>{n}</option>)}</SelectField> : null}
    <div className="grid-2">
      <TextField label="Name" required mono value={name} onChange={(e) => { edit(); setName(e.target.value); }} disabled={Boolean(existing)} autoFocus={!existing} hint="2–63 lowercase letters, digits or hyphens, starting with a letter." />
      <TextField label="Description" value={description} onChange={(e) => { edit(); setDescription(e.target.value); }} />
    </div>
    <p className="small muted">Type: <strong>Vault / OpenBao Transit</strong>. Configure a Transit key, not a KV secret mount.</p>
    {configLocked ? <Callout tone="info">Public configuration is locked while this provider is referenced by a cluster or retained keyring. You can still update its description or replace its stored credential.</Callout> : null}
    <TextField label="KMS address" required mono value={form.address} onChange={(e) => update({ address: e.target.value })} disabled={configLocked} placeholder="https://kms.example.com" hint="HTTPS origin reachable by the control plane and every cluster member." />
    <div className="grid-2">
      <TextField label="Transit mount" required mono value={form.transitMount} onChange={(e) => update({ transitMount: e.target.value })} disabled={configLocked} />
      <TextField label="KMS key name" required mono value={form.keyName} onChange={(e) => update({ keyName: e.target.value })} disabled={configLocked} />
    </div>
    <SelectField label="Authentication" value={form.auth} onChange={(e) => { update({ auth: e.target.value as 'token' | 'approle' }); setCredential(''); }} disabled={configLocked}>
      <option value="token">Vault token</option><option value="approle">AppRole</option>
    </SelectField>
    {form.auth === 'approle' ? <div className="grid-2"><TextField label="AppRole mount" mono value={form.approleMount} onChange={(e) => update({ approleMount: e.target.value })} disabled={configLocked} /><TextField label="AppRole role ID" required mono value={form.roleId} onChange={(e) => update({ roleId: e.target.value })} disabled={configLocked} /></div> : null}
    <TextField label={`${form.auth === 'approle' ? 'AppRole SecretID' : 'KMS credential'}${existing ? ' (leave empty to keep)' : ' (optional)'}`} type="password" autoComplete="off" value={credential} onChange={(e) => { edit(); setCredential(e.target.value); }} hint={existing ? `Stored credential: ${existing.credentialConfigured ? 'configured' : 'not configured'}. It is never returned. Enter a replacement only to change it.` : 'For automatic unlock, stored sealed in the control plane. Leave empty for manual mode only; use one-time credentials at create and unlock.'} />
    <details className="small"><summary>Advanced TLS and Vault namespace</summary><div className="stack" style={{ marginTop: 12 }}>
      <TextField label="Vault namespace (optional)" mono value={form.vaultNamespace} onChange={(e) => update({ vaultNamespace: e.target.value })} disabled={configLocked} />
      <TextField label="TLS server name (optional)" mono value={form.tlsServerName} onChange={(e) => update({ tlsServerName: e.target.value })} disabled={configLocked} />
      <TextAreaField label="CA certificate PEM (optional)" mono rows={4} value={form.caPEM} onChange={(e) => update({ caPEM: e.target.value })} disabled={configLocked} hint="Public CA certificate only, never a private key. Leave empty to trust the system roots." />
    </div></details>
    {errors.length && (form.address || form.keyName) ? <Callout tone="warn"><ul style={{ margin: 0, paddingLeft: 18 }}>{errors.map((e) => <li key={e}>{e}</li>)}</ul></Callout> : null}
    <p className="xs faint">The credential is write-only. It is cleared from this dialog after submission, including a failed request. Never paste a token or SecretID into public fields.</p>
  </Dialog>;
}

function VerifyDialog({ provider, onClose }: { provider: Provider; onClose: () => void }) {
  const queryClient = useQueryClient();
  const submission = useIdempotencyKey();
  const [credential, setCredential] = useState('');
  const [result, setResult] = useState<Schemas['KMSProviderVerifyResult'] | null>(null);
  const verify = useLocalRequest({
    request: (body: Schemas['KMSProviderVerifyRequest']) => unwrap(api.POST('/kms-providers/{kms}/verify', { headers: idempotencyHeaders(submission.key), params: { path: { kms: provider.name }, query: { namespace: provider.namespace || DEFAULT_NAMESPACE } }, body })),
    onSuccess: (response) => { setResult(response); submission.reset(); },
    onSettled: () => { setCredential(''); void queryClient.invalidateQueries({ queryKey: keys.kmsProviders }); },
  });
  const close = () => { setCredential(''); setResult(null); submission.reset(); onClose(); };
  const valid = provider.credentialConfigured || Boolean(credential);
  const submit = () => {
    if (!valid) return false;
    const body = credential ? { credential } : {};
    setCredential('');
    return verify.run(body);
  };
  return <Dialog open onClose={close} title={`Verify ${provider.name}`} busy={verify.isPending} error={verify.error} onSubmit={result ? undefined : submit} footer={result ? <Button onClick={close}>Close</Button> : <><Button onClick={close} disabled={verify.isPending}>Cancel</Button><Button type="submit" variant="primary" disabled={!valid} loading={verify.isPending}>Verify access</Button></>}>
    {result ? <div className="stack"><Callout tone={result.verified ? 'ok' : 'danger'} title={result.verified ? 'Access verified' : 'Verification failed'}>{result.message}</Callout><KV items={[
      ['Key identity', keyIdentityLabel(result.key) ?? 'not reported'],
      ['Minimum decrypt version', result.key?.minDecryptVersion !== undefined ? `v${result.key.minDecryptVersion}` : 'not reported'],
      ['Rotatable', result.key ? result.key.rotatable ? 'yes' : 'no' : 'not reported'],
      ['Checked', <Time iso={result.checkedAt} exact />],
    ]} /></div> : <>
      <p className="small">Check KMS access and record the verified key identity. A supplied credential is used only for this check and is never stored.</p>
      <TextField label={provider.credentialConfigured ? 'One-time KMS credential (optional)' : 'One-time KMS credential'} type="password" required={!provider.credentialConfigured} autoComplete="off" autoFocus value={credential} onChange={(e) => { setCredential(e.target.value); submission.reset(); verify.reset(); }} hint={provider.credentialConfigured ? 'Leave empty to use the configured credential. A one-time credential does not replace it.' : 'No stored credential is configured. Enter a Vault token or AppRole SecretID.'} />
    </>}
  </Dialog>;
}
