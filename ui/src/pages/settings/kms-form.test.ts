// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { kmsDeleteReason, vaultConfig, vaultForm, vaultFormErrors } from './kms-form.ts';

const config = { address: 'https://kms.example.test', transitMount: 'transit', keyName: 'karakoram', auth: 'token' };

test('Vault public fields round-trip without credential fields', () => {
  const form = vaultForm(config);
  assert.deepEqual(vaultConfig(form), config);
  assert.deepEqual(vaultFormErrors(form), []);
  const input = { ...config, credential: 'not-a-public-field', token: 'not-a-public-field', extra: 'ignored' };
  assert.equal(JSON.stringify(vaultConfig(vaultForm(input))).includes('not-a-public-field'), false);
  assert.equal(JSON.stringify(vaultForm(input)).includes('extra'), false);
});

test('AppRole fields are emitted only for AppRole authentication', () => {
  const form = { ...vaultForm(config), auth: 'approle' as const, roleId: 'role-id', approleMount: 'auth/team' };
  assert.deepEqual(vaultConfig(form), { ...config, auth: 'approle', roleId: 'role-id', approleMount: 'auth/team' });
  assert.deepEqual(vaultFormErrors(form), []);
  const token = vaultConfig({ ...form, auth: 'token' });
  assert.equal('roleId' in token, false);
  assert.equal('approleMount' in token, false);
  assert.match(vaultFormErrors({ ...form, roleId: '' }).join(), /role ID/);
});

test('public optional fields, defaults and whitespace normalize without leaking credentials', () => {
  const form = { ...vaultForm(config), address: ` ${config.address} `, keyName: ' karakoram ', transitMount: '', vaultNamespace: ' team ', tlsServerName: ' kms.example.test ', caPEM: ' CERTIFICATE ' };
  assert.deepEqual(vaultConfig(form), { ...config, namespace: 'team', tlsServerName: 'kms.example.test', caPEM: 'CERTIFICATE' });
  assert.equal(vaultForm().transitMount, 'transit');
  assert.equal(vaultForm({ auth: 'unknown' }).auth, 'token');
  assert.equal(vaultForm({ address: 1 }).address, '');
});

test('KMS origins reject credentials and remote HTTP and mount and key fields stay constrained', () => {
  const form = vaultForm(config);
  for (const address of ['http://kms.example.test', 'https://user:pass@kms.example.test', 'https://kms.example.test/path', 'https://kms.example.test?token=value', 'https://kms.example.test#key', 'not-an-origin']) assert.match(vaultFormErrors({ ...form, address }).join(), /HTTPS KMS origin/, address);
  assert.deepEqual(vaultFormErrors({ ...form, address: 'http://localhost:8200' }), []);
  assert.deepEqual(vaultFormErrors({ ...form, address: 'http://127.0.0.1:8200' }), []);
  assert.match(vaultFormErrors({ ...form, keyName: 'key/name' }).join(), /Key name/);
  assert.match(vaultFormErrors({ ...form, transitMount: '/transit/' }).join(), /Transit mount/);
  assert.match(vaultFormErrors({ ...form, auth: 'approle', roleId: 'id', approleMount: '/approle/' }).join(), /AppRole mount/);
});

test('a provider cannot be deleted while clusters or retained keyrings reference it', () => {
  assert.equal(kmsDeleteReason({ usedBy: [] }), undefined);
  assert.match(kmsDeleteReason({ usedBy: ['orders'] })!, /Cannot delete/);
});
