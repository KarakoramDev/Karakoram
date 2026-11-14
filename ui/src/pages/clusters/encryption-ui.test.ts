// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import { test } from 'node:test';
import assert from 'node:assert/strict';
import { register } from 'node:module';
import { readFileSync } from 'node:fs';
import { createElement, type ReactNode } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { MemoryRouter, Outlet, Route, Routes } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { Schemas } from '@/api/client';
import type { ClusterContext } from './detail/ClusterDetail';
import { DATA_LOSS_WARNING, EMPTY_ENCRYPTION } from './encryption.ts';

register('../../../test/tsx-loader.mjs', import.meta.url);
// Static imports run before registration; the Node loader must handle TSX and Vite aliases first.
const { EncryptionSection } = await import('./wizard/EncryptionSection.tsx');
const { EncryptionBanners, EncryptionPanel } = await import('./detail/Encryption.tsx');
const { WizardNavigation } = await import('./wizard/Navigation.tsx');
const { OperationsTable } = await import('./detail/OperationsTab.tsx');
const { ErrorBlock } = await import('../../components/ui/Primitives.tsx');
const { ApiError, errorMessage, unwrap } = await import('../../api/client.ts');

const kms: Schemas['KMSProvider'] = {
  namespace: 'production', name: 'vault-prod', type: 'vault', config: {},
  credentialConfigured: true, usedBy: ['orders'], createdAt: '', updatedAt: '',
};
const cluster: Schemas['Cluster'] = {
  namespace: 'production', name: 'orders', generation: 1, createdAt: '', updatedAt: '',
  spec: {
    provider: 'postgres', version: '17.11', topology: { type: 'single' },
    components: { engine: { replicas: 1, resources: { cpuMode: 'SHARED', minCpu: 1, maxCpu: 2, minRam: 1, maxRam: 2, minDisk: 5, maxDisk: 10 } } },
    encryption: { mode: 'manual', kms: 'vault-prod', acknowledgeDataLoss: true, uid: 'cluster-id', acknowledgedBy: 'operator', acknowledgedAt: '2026-01-01T00:00:00Z' },
  },
  status: {
    phase: 'Degraded', observedGeneration: 1, members: [],
    conditions: [{ type: 'EncryptionKeyReachableFromPlatform', status: 'True', reason: 'SamePlatform', message: 'The key is reachable from this platform.', lastTransitionTime: '2026-01-01T00:00:00Z' }],
    encryption: {
      mode: 'manual', kms: 'vault-prod', state: 'Locked', lockedMembers: ['ordersn0'],
      keys: [{ id: 'entry-1', kmsKey: { name: 'karakoram', version: 3, rotatable: true }, kcv: '0123456789abcdef', imported: true, active: true }],
      lastRotation: { operationId: 'rotate-1', phase: 'Succeeded', at: '2026-01-01T00:00:00Z' },
    },
  },
};

function render(element: ReactNode, context?: ClusterContext) {
  const client = new QueryClient({ defaultOptions: { queries: { enabled: false, retry: false, gcTime: 0 } } });
  try {
    return renderToStaticMarkup(createElement(QueryClientProvider, { client }, createElement(MemoryRouter, null, context
      ? createElement(Routes, null, createElement(Route, { element: createElement(Outlet, { context }) }, createElement(Route, { index: true, element })))
      : element)));
  } finally {
    client.clear();
  }
}

const context = (allowed: 'unlock' | 'update' | false): ClusterContext => ({ cluster, namespace: 'production', name: 'orders', base: '/clusters/production/orders', provider: undefined, can: (action) => action === allowed });

test('manual wizard mode includes the exact acknowledgement and a write-only password field', () => {
  const markup = render(createElement(EncryptionSection, {
    value: { ...EMPTY_ENCRYPTION, mode: 'manual', kms: 'vault-prod' }, onChange: () => {}, namespace: 'production', providers: [kms], pending: false, error: null, retry: () => {}, showErrors: true,
  }));
  assert.ok(markup.includes(DATA_LOSS_WARNING));
  assert.match(markup, /type="password"[^>]*autoComplete="off"/);
  assert.match(markup, /type="checkbox" required=""/);
  assert.match(markup, /Encryption cannot be enabled, disabled/);
  assert.match(markup, /Protects data at rest only/);
  assert.match(markup, /Every agent\/container restart leaves that member Locked/);
  assert.match(markup, /Database-only restarts under the running unlocked agent stay unlocked/);
});

test('automatic mode warns about stored credentials and off mode has no credential input', () => {
  const props = { value: EMPTY_ENCRYPTION, onChange: () => {}, namespace: 'production', providers: [kms], pending: false, error: null, retry: () => {}, showErrors: false };
  const automatic = render(createElement(EncryptionSection, { ...props, value: { ...EMPTY_ENCRYPTION, mode: 'automatic' } }));
  assert.match(automatic, /control plane stores a sealed KMS credential/);
  assert.doesNotMatch(automatic, /type="password"/);
  const off = render(createElement(EncryptionSection, props));
  assert.doesNotMatch(off, /type="password"|type="checkbox"/);
});

test('Create stays disabled until the encryption acknowledgement and fields are valid', () => {
  const props = { step: 'review' as const, validation: { basics: [], topology: [], resources: [], backups: [], access: [] }, setStep: () => {}, touchStep: () => {}, pending: false, onCancel: () => {}, onSubmit: () => {} };
  assert.match(render(createElement(WizardNavigation, { ...props, createDisabled: true })), /<button[^>]*disabled=""[^>]*>Create cluster/);
  assert.doesNotMatch(render(createElement(WizardNavigation, { ...props, createDisabled: false })), /<button[^>]*disabled=""[^>]*>Create cluster/);
});

test('persistent banners disclose Locked state and allow unlocking only with clusters:unlock', () => {
  const allowed = render(createElement(EncryptionBanners, { context: context('unlock') }));
  assert.match(allowed, /Locked — database members cannot start/);
  assert.match(allowed, /ordersn0/);
  assert.match(allowed, /Unlock…/);
  assert.ok(allowed.includes(DATA_LOSS_WARNING));
  assert.match(allowed, /The key is reachable from this platform/);
  const denied = render(createElement(EncryptionBanners, { context: context('update') }));
  assert.match(denied, /clusters:unlock/);
  assert.doesNotMatch(denied, />Unlock…</);
  const plain = { ...context(false), cluster: { ...cluster, spec: { ...cluster.spec, encryption: undefined } } };
  assert.equal(render(createElement(EncryptionBanners, { context: plain })), '');
});

test('the overview panel displays keyring identity, KCV, origin, state and last rotation', () => {
  const markup = render(createElement(EncryptionPanel), context('update'));
  assert.match(markup, /manual/);
  assert.match(markup, /vault-prod/);
  assert.match(markup, /Locked/);
  assert.match(markup, /entry-1/);
  assert.match(markup, /karakoram/);
  assert.match(markup, />v3</);
  assert.match(markup, /0123456789abcdef/);
  assert.match(markup, /Imported/);
  assert.match(markup, /Active/);
  assert.match(markup, /Succeeded/);
  assert.match(markup, /href="\/operations\/rotate-1"/);
  assert.match(markup, /Rotate keys…/);
  assert.doesNotMatch(render(createElement(EncryptionPanel), context(false)), /Rotate keys…/);
});

test('encryption rotation uses the shared operation kind, progress and detail links', () => {
  const operation: Schemas['Operation'] = {
    id: 'rotate-1', namespace: 'production', cluster: 'orders',
    type: 'encryption-rotate', phase: 'Running', progress: 50,
    target: { kind: 'cluster', name: 'orders' },
    message: 'Rewrapping retained keys', createdAt: '2026-01-01T00:00:00Z',
  };
  const markup = render(createElement(OperationsTable, { items: [operation], showCluster: true, showNamespace: true }));
  assert.match(markup, />encryption-rotate</);
  assert.match(markup, /aria-label="encryption-rotate progress"/);
  assert.match(markup, /href="\/operations\/rotate-1"/);
  assert.match(markup, /href="\/clusters\/production\/orders"/);
  assert.match(markup, /Rewrapping retained keys/);
});

test('create, verify and unlock KMS gateway failures preserve useful server messages', async () => {
  // These actions share unwrap and ErrorBlock (directly or inside Dialog).
  for (const action of ['create', 'verify', 'unlock']) {
    for (const failure of [
      { status: 502, code: 'kms_denied', message: 'KMS denied the request' },
      { status: 502, code: 'kms_error', message: 'KMS key operation failed' },
      { status: 503, code: 'kms_unreachable', message: 'KMS is unreachable' },
    ]) {
      let cause: unknown;
      try {
        await unwrap(Promise.resolve({ error: { code: failure.code, message: failure.message }, response: new Response(null, { status: failure.status }) }));
      } catch (error) {
        cause = error;
      }
      assert.ok(cause instanceof ApiError, action);
      assert.equal(cause.status, failure.status);
      assert.equal(cause.code, failure.code);
      assert.ok(errorMessage(cause).includes(failure.message), action);
      const markup = render(createElement(ErrorBlock, { error: cause }));
      assert.match(markup, /Request failed/);
      assert.ok(markup.includes(failure.message), action);
      assert.doesNotMatch(markup, /undefined|\[object Object\]/);
    }
  }
});

test('unlock and rotation credential re-entry cannot reset the submitted idempotency key', () => {
  const source = readFileSync(new URL('./detail/Encryption.tsx', import.meta.url), 'utf8');
  const handlers = [...source.matchAll(/label="One-time KMS credential"[^\n]*?onChange=\{\(e\) => \{([^}]+)\}\}/g)];
  assert.equal(handlers.length, 2);
  for (const [, handler] of handlers) {
    assert.match(handler!, /setCredential\(e.target.value\)/);
    assert.doesNotMatch(handler!, /submission\.reset/);
  }
  assert.match(source, /useSubmissionKey\(JSON.stringify\(\{ namespace, name, ttlSeconds: seconds \?\? UNLOCK_TTL.default \}\)\)/);
  assert.match(source, /const close = \(\) => \{ setCredential\(''\); submission.reset\(\); onClose\(\); \}/);
  const wizard = readFileSync(new URL('./ClusterWizard.tsx', import.meta.url), 'utf8');
  assert.match(wizard, /if \(encryptionIntentChanged\(encryption, draft\)\) editAttempt\(\); else create.reset\(\)/);
});

test('the encryption panel distinguishes agent/container restarts from database-only restarts', () => {
  const markup = render(createElement(EncryptionPanel), context('update'));
  assert.match(markup, /An agent\/container restart leaves the member Locked/);
  assert.match(markup, /Database-only restarts under the running unlocked agent stay unlocked/);
});
