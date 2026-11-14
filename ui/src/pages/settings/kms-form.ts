// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import type { Schemas } from '@/api/client';

export interface VaultForm {
  address: string;
  transitMount: string;
  keyName: string;
  vaultNamespace: string;
  caPEM: string;
  tlsServerName: string;
  auth: 'token' | 'approle';
  approleMount: string;
  roleId: string;
}

/** Public fields only: credentials must stay in a separate, dialog-local password field. */
export function vaultForm(config: Schemas['KMSProvider']['config'] = {}): VaultForm {
  const text = (key: string, fallback = '') => typeof config[key] === 'string' ? config[key] as string : fallback;
  return {
    address: text('address'), transitMount: text('transitMount', 'transit'), keyName: text('keyName'),
    vaultNamespace: text('namespace'), caPEM: text('caPEM'), tlsServerName: text('tlsServerName'),
    auth: config.auth === 'approle' ? 'approle' : 'token', approleMount: text('approleMount', 'approle'), roleId: text('roleId'),
  };
}

export function vaultConfig(form: VaultForm): Schemas['KMSProviderInput']['config'] {
  return {
    address: form.address.trim(), transitMount: form.transitMount.trim() || 'transit', keyName: form.keyName.trim(), auth: form.auth,
    ...(form.vaultNamespace.trim() ? { namespace: form.vaultNamespace.trim() } : {}),
    ...(form.caPEM.trim() ? { caPEM: form.caPEM.trim() } : {}),
    ...(form.tlsServerName.trim() ? { tlsServerName: form.tlsServerName.trim() } : {}),
    ...(form.auth === 'approle' ? { approleMount: form.approleMount.trim() || 'approle', roleId: form.roleId.trim() } : {}),
  };
}

export function vaultFormErrors(form: VaultForm): string[] {
  const errors: string[] = [];
  try {
    const u = new URL(form.address.trim());
    if (!(u.protocol === 'https:' || u.protocol === 'http:' && ['localhost', '127.0.0.1'].includes(u.hostname)) || u.username || u.password || u.search || u.hash || (u.pathname !== '' && u.pathname !== '/')) throw new Error();
  } catch {
    errors.push('Use an HTTPS KMS origin without credentials, a path, query or fragment. HTTP is accepted only on localhost.');
  }
  if (!/^[a-zA-Z0-9_-]+$/.test(form.keyName.trim())) errors.push('Key name must contain letters, digits, underscores or hyphens.');
  const mount = /^[a-zA-Z0-9_-]+(?:\/[a-zA-Z0-9_-]+)*$/;
  if (!mount.test(form.transitMount.trim() || 'transit')) errors.push('Transit mount must be a slash-separated mount path without a leading or trailing slash.');
  if (form.auth === 'approle') {
    if (!mount.test(form.approleMount.trim() || 'approle')) errors.push('AppRole mount must be a slash-separated mount path without a leading or trailing slash.');
    if (!/^[!-~]+$/.test(form.roleId.trim())) errors.push('Enter the AppRole role ID.');
  }
  return errors;
}

export function kmsDeleteReason(provider: Pick<Schemas['KMSProvider'], 'usedBy'>): string | undefined {
  return provider.usedBy.length ? 'Cannot delete: referenced by a cluster or retained keyring. Remove every reference first.' : undefined;
}
