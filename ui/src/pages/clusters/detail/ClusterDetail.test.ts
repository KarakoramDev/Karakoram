// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Karakoram Authors

import assert from 'node:assert/strict';
import { register } from 'node:module';
import test from 'node:test';
import { createElement } from 'react';
import { act, create, type ReactTestRenderer } from 'react-test-renderer';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { Schemas } from '@/api/client';

register('../../../../test/tsx-loader.mjs', import.meta.url);
// Static imports run before registration; load TSX only after installing the JSX/alias loader.
const { ClusterDetailLayout } = await import('./ClusterDetail.tsx');
const { AuthProvider } = await import('../../../auth/session.tsx');
const { ToastProvider } = await import('../../../components/ui/Toast.tsx');
const { api } = await import('../../../api/client.ts');
const { keys } = await import('../../../api/keys.ts');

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
    encryption: { mode: 'manual', kms: 'vault-prod', state: 'Locked', lockedMembers: ['ordersn0'], keys: [] },
  },
};

test('detail status refreshes retain exactly one set of encryption banners', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const previousWindow = Object.getOwnPropertyDescriptor(globalThis, 'window');
  Object.defineProperty(globalThis, 'window', { configurable: true, value: new EventTarget() });
  t.after(() => {
    if (previousWindow) Object.defineProperty(globalThis, 'window', previousWindow);
    else Reflect.deleteProperty(globalThis, 'window');
  });
  t.mock.method(api, 'GET', async () => ({ data: { subject: 'operator', groups: [], permissions: [] }, response: new Response() }));
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false, gcTime: 0 } } });
  client.setQueryData(keys.cluster(cluster.namespace, cluster.name), cluster);
  client.setQueryData(keys.providers, { items: [] });
  let view: ReactTestRenderer | undefined;
  const assertBanners = () => {
    assert.ok(view);
    // Inspect the host output: stale children can remain mounted after their fibers disappear.
    const output = JSON.stringify(view.toJSON());
    for (const title of ['Locked — database members cannot start', 'Encryption at rest — keep KMS access safe', 'KMS key reachable from this platform']) {
      assert.equal(output.split(JSON.stringify(title)).length - 1, 1, title);
    }
  };
  try {
    await act(async () => {
      view = create(createElement(QueryClientProvider, { client },
        createElement(AuthProvider, null, createElement(ToastProvider, null,
          createElement(MemoryRouter, { initialEntries: ['/clusters/production/orders'] },
            createElement(Routes, null, createElement(Route, { path: '/clusters/:namespace/:name', element: createElement(ClusterDetailLayout) })))))));
    });
    assertBanners();
    for (const observedGeneration of [2, 3]) {
      await act(async () => {
        client.setQueryData(keys.cluster(cluster.namespace, cluster.name), {
          ...cluster, status: { ...cluster.status, observedGeneration, message: `Status refresh ${observedGeneration}` },
        });
        t.mock.timers.tick(0);
      });
      assertBanners();
      assert.ok(JSON.stringify(view!.toJSON()).includes(`Status refresh ${observedGeneration}`));
    }
  } finally {
    await act(async () => view?.unmount());
    client.clear();
  }
});
