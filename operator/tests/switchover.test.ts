import { describe, it, expect, vi, Mock } from 'vitest';
import { execFileSync, spawn, spawnSync } from 'child_process';
import { chmodSync, mkdtempSync, readFileSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import { KubeConfig, V1Job } from '@kubernetes/client-node';
import { FirebirdClusterController } from '../src/controllers/firebirdcluster.controller';
import { TARGET_PRIMARY_ANNOTATION, buildSwitchoverJob, promotionRounds } from '../src/utils/switchover';
import { metrics } from '../src/utils/metrics';
import { agent, agentBin } from './helpers/implementations';
import { fakeSegmentServer } from './helpers/segment-auth';
import { FirebirdCluster, SwitchoverStatus } from '../src/types';

const makeCluster = (target?: string, status?: FirebirdCluster['status']): FirebirdCluster => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdCluster',
  metadata: {
    name: 'db',
    namespace: 'default',
    uid: 'c',
    ...(target ? { annotations: { [TARGET_PRIMARY_ANNOTATION]: target } } : {}),
  },
  spec: { instances: 3, storage: { size: '1Gi' }, replication: { enabled: true } },
  ...(status ? { status } : {}),
});

const pod = (name: string, uid: string, ready = true) => ({
  metadata: { name, uid },
  status: { phase: 'Running', conditions: [{ type: 'Ready', status: ready ? 'True' : 'False' }] },
});

function setup(opts: { pods?: object[]; job?: V1Job; stored?: FirebirdCluster; lease?: string; jobPods?: object[]; segment?: Mock } = {}) {
  const notFound = Object.assign(new Error('Not Found'), { code: 404 });
  const api: Record<string, Mock> = {
    listNamespacedPod: vi.fn().mockImplementation(({ labelSelector }: { labelSelector?: string }) =>
      Promise.resolve({
        items: labelSelector?.startsWith('job-name=')
          ? (opts.jobPods ?? [])
          : (opts.pods ?? [pod('db-0', 'u0'), pod('db-1', 'u1'), pod('db-2', 'u2')]),
      }),
    ),
    // the Lease the operator created: owned by the cluster (one without is adopted)
    readNamespacedLease: vi.fn().mockResolvedValue({
      metadata: { ownerReferences: [{ apiVersion: 'firebird.cloudnative-firebird.io/v1', kind: 'FirebirdCluster', name: 'db', uid: 'c', controller: true }] },
      spec: { holderIdentity: opts.lease ?? 'db-0' },
    }),
    getNamespacedCustomObject: opts.stored ? vi.fn().mockResolvedValue(opts.stored) : vi.fn().mockRejectedValue(notFound),
    readNamespacedJob: opts.job ? vi.fn().mockResolvedValue(opts.job) : vi.fn().mockRejectedValue(notFound),
    readNamespacedConfigMap: vi.fn().mockResolvedValue({ data: {} }),
  };
  const calls: Record<string, Mock> = {};
  const fn = (m: string): Mock =>
    (calls[m] ??=
      api[m] ??
      (m.startsWith('read') || m.startsWith('get')
        ? vi.fn().mockRejectedValue(notFound)
        : m.startsWith('list')
          ? vi.fn().mockResolvedValue({ items: [] })
          : vi.fn().mockResolvedValue({})));
  const kubeConfig = new KubeConfig();
  vi.spyOn(kubeConfig, 'makeApiClient').mockReturnValue(new Proxy({}, { get: (_t, p: string) => fn(p) }) as never);
  const status = () => {
    const c = fn('patchNamespacedCustomObjectStatus').mock.calls;
    return c[c.length - 1][0].body[0].value;
  };
  const cmData = () => {
    const c = fn('patchNamespacedConfigMap').mock.calls;
    return c.length ? c[c.length - 1][0].body.data : undefined;
  };
  const created = () => fn('createNamespacedJob').mock.calls.map((c) => c[0].body as V1Job);
  const segment = opts.segment ?? vi.fn().mockRejectedValue(new Error('unreachable'));
  return { controller: new FirebirdClusterController(kubeConfig, segment), fn, status, cmData, created, segment };
}

const done = (type: 'Complete' | 'Failed'): V1Job => ({ status: { conditions: [{ type, status: 'True' }] } });

describe('planned switchover', () => {
  it('starts the switchover Job against the current primary, the target and the other ready replicas', async () => {
    const s = setup({ pods: [pod('db-0', 'u0'), pod('db-1', 'u1'), pod('db-2', 'u2'), pod('db-3', 'u3', false)] });
    await s.controller.reconcile({ ...makeCluster('db-1'), spec: { ...makeCluster().spec, instances: 4 } });
    const job = s.created().find((j) => j.metadata?.name === 'db-switchover')!;
    const env = Object.fromEntries(job.spec!.template.spec!.containers[0].env!.map((e) => [e.name, e.value]));
    expect(env.OLD_PRIMARY).toBe('db-0.db-headless');
    expect(env.TARGET).toBe('db-1.db-headless');
    expect(env.REPLICAS).toBe('db-2.db-headless');
    // no switchoverDelay: the clients are disconnected at once
    expect(env.SWITCHOVER_DELAY_SECONDS).toBe('0');
    expect(s.status().switchover).toMatchObject({ target: 'db-1', from: 'db-0', phase: 'Stopping', message: 'stopping writes on the primary' });
  });

  it('gives the clients spec.switchoverDelay to finish, and says so', async () => {
    const s = setup();
    await s.controller.reconcile({ ...makeCluster('db-1'), spec: { ...makeCluster().spec, switchoverDelay: 45 } });
    const job = s.created().find((j) => j.metadata?.name === 'db-switchover')!;
    expect(job.spec!.template.spec!.containers[0].env).toContainEqual({ name: 'SWITCHOVER_DELAY_SECONDS', value: '45' });
    expect(s.status().switchover).toMatchObject({ phase: 'Stopping', message: 'stopping writes on the primary (new clients are refused; its clients have up to 45s to finish)' });
  });

  it('takes the primary out of the primary Service while it is being stopped, back in if the switchover fails', async () => {
    const labels = (s: ReturnType<typeof setup>, pod: string) =>
      s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].name === pod).map((c) => c[0].body);
    // starting: the same reconcile labels the primary "stopping" (the Service selects role=primary)
    const s = setup();
    await s.controller.reconcile({ ...makeCluster('db-1'), spec: { ...makeCluster().spec, switchoverDelay: 45 } });
    expect(labels(s, 'db-0')).toEqual([[{ op: 'add', path: '/metadata/labels', value: { 'firebird.cloudnative-firebird.io/role': 'stopping', 'firebird.cloudnative-firebird.io/read-routable': 'false' } }]]);
    expect(labels(s, 'db-1')[0][0].value['firebird.cloudnative-firebird.io/role']).toBe('replica');
    // still stopping (the Job runs): stays out, and gets no read-only traffic either
    const stopping = setup({ job: {}, stored: makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }) });
    await stopping.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(labels(stopping, 'db-0')[0][0].value['firebird.cloudnative-firebird.io/role']).toBe('stopping');
    // the Job failed: the old primary is back as the primary
    const failed = setup({ job: done('Failed'), stored: makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }) });
    await failed.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(failed.status().switchover.phase).toBe('Failed');
    expect(labels(failed, 'db-0')[0][0].value['firebird.cloudnative-firebird.io/role']).toBe('primary');
  });

  it('cancels a switchover still stopping writes when targetPrimary names the old primary again', async () => {
    const stopping: SwitchoverStatus = { kind: 'switchover', target: 'db-1', from: 'db-0', phase: 'Stopping' };
    const events = (s: ReturnType<typeof setup>) => s.fn('createNamespacedEvent').mock.calls.map((c) => c[0].body.reason);
    // kubectl firebird promote --force db db-0: the Job is deleted first, with its pod
    const asked = setup({ job: {}, stored: makeCluster('db-0', { switchover: stopping }) });
    await asked.controller.reconcile(makeCluster('db-0', { switchover: stopping }));
    expect(asked.fn('deleteNamespacedJob')).toHaveBeenCalledWith({ name: 'db-switchover', namespace: 'default', propagationPolicy: 'Foreground' });
    expect(asked.status().switchover).toMatchObject({ phase: 'Stopping', cancelling: true, message: expect.stringContaining('cancelling') });
    expect(events(asked)).toContain('SwitchoverCancelled');
    expect(asked.created()).toEqual([]);

    // still being deleted (the Job, or its pod): nothing else, and the Job is not created again
    const cancelling = { ...stopping, cancelling: true };
    for (const opts of [{ job: {} }, { jobPods: [{ metadata: { name: 'db-switchover-x' } }] }]) {
      const s = setup({ ...opts, stored: makeCluster('db-0', { switchover: cancelling }) });
      await s.controller.reconcile(makeCluster('db-0', { switchover: cancelling }));
      expect(s.created()).toEqual([]);
      expect(s.fn('patchNamespacedCustomObjectStatus')).not.toHaveBeenCalledWith(
        expect.objectContaining({ body: [expect.objectContaining({ value: expect.objectContaining({ switchover: expect.objectContaining({ phase: 'Failed' }) }) })] }),
      );
    }

    // gone, and the target not promoted: the old primary is unfenced and stays primary
    const back = setup({ stored: makeCluster('db-0', { switchover: cancelling }) });
    await back.controller.reconcile(makeCluster('db-0', { switchover: cancelling }));
    expect(back.status().switchover).toMatchObject({ phase: 'Failed', message: 'cancelled before db-1 was promoted; db-0 stays primary' });
    expect(back.status().switchover.cancelling).toBeUndefined();
    expect(back.created().map((j) => j.metadata?.name)).toEqual(['db-0-fencing']);
    expect(back.created()[0].metadata?.labels).toMatchObject({ 'firebird.cloudnative-firebird.io/fencing-action': 'unfence' });
    expect(back.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
    expect(events(back)).toContain('SwitchoverCancelled');
    // and stays cancelled: targetPrimary names the primary
    const after = setup({ stored: makeCluster('db-0', { switchover: back.status().switchover }) });
    await after.controller.reconcile(makeCluster('db-0', { switchover: back.status().switchover }));
    expect(after.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
  });

  it('completes a cancelled switchover whose Job had promoted the target already', async () => {
    const cancelling: SwitchoverStatus = { kind: 'switchover', target: 'db-1', from: 'db-0', phase: 'Stopping', cancelling: true };
    const segment = vi.fn().mockImplementation(async (host: string, _port: number, line: string) =>
      host.startsWith('db-1.') && line.endsWith(' POSITION') ? ['OK primary'] : ['OK 40 0 0'],
    );
    const s = setup({ segment, stored: makeCluster('db-0', { switchover: cancelling }) });
    await s.controller.reconcile(makeCluster('db-0', { switchover: cancelling }));
    expect(s.status().switchover).toMatchObject({ phase: 'Promoting', promotedInPlace: true });
    expect(s.status().switchover.cancelling).toBeUndefined();
    // targetPrimary names the new primary again, so nothing switches back
    expect(s.fn('patchNamespacedCustomObject')).toHaveBeenCalledWith(
      expect.objectContaining({ body: { metadata: { annotations: { [TARGET_PRIMARY_ANNOTATION]: 'db-1' } } } }),
      expect.anything(),
    );
    expect(s.created().some((j) => j.metadata?.name === 'db-0-fencing')).toBe(false);
  });

  it('does nothing when the target is already the primary', async () => {
    const s = setup();
    await s.controller.reconcile(makeCluster('db-0'));
    expect(s.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
  });

  it('refuses an unknown, unready or fenced target', async () => {
    for (const [target, pods, fenced, message] of [
      ['db-7', undefined, [], /not an instance/],
      ['db-1', [pod('db-0', 'u0'), pod('db-1', 'u1', false)], [], /not ready/],
      ['db-1', undefined, ['db-1'], /fenced/],
    ] as const) {
      const s = setup({ pods: pods as object[] | undefined });
      const cluster = makeCluster(target, { fencedInstances: [...fenced] });
      await s.controller.reconcile(cluster);
      expect(s.status().switchover).toMatchObject({ phase: 'Failed', message: expect.stringMatching(message) });
      expect(s.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
    }
  });

  it('does not retry a failed switchover to the same target', async () => {
    const s = setup();
    const failed: SwitchoverStatus = { target: 'db-1', from: 'db-0', phase: 'Failed', message: 'x' };
    await s.controller.reconcile(makeCluster('db-1', { switchover: failed }));
    expect(s.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
  });

  it('moves the primary once the Job confirmed the replicas caught up', async () => {
    const s = setup({ job: done('Complete'), pods: [pod('db-0', 'u0'), pod('db-1', 'u1'), pod('db-2', 'u2', false)] });
    const stopping: SwitchoverStatus = { target: 'db-1', from: 'db-0', phase: 'Stopping' };
    await s.controller.reconcile(makeCluster('db-1', { switchover: stopping }));

    expect(s.fn('patchNamespacedLease').mock.calls[0][0].body[0]).toEqual({
      op: 'replace',
      path: '/spec/holderIdentity',
      value: 'db-1',
    });
    const data = s.cmData();
    expect(data.primary).toBe('db-1.db-headless');
    expect(data.promote).toBe('db-1 u1\n');
    expect(data.demote).toBe('db-0 u0\n');
    // the unready replica may have missed segments: re-seeded
    expect(data.reseed).toBe('db-2 u2\n');
    const restarted = s.fn('deleteNamespacedPod').mock.calls.map((c) => c[0].name).sort();
    expect(restarted).toEqual(['db-0', 'db-1', 'db-2']);
    // the ConfigMap carries the directives before the pods restart
    expect(s.fn('patchNamespacedConfigMap').mock.invocationCallOrder[0]).toBeLessThan(
      s.fn('deleteNamespacedPod').mock.invocationCallOrder[0],
    );
    expect(s.status().switchover).toMatchObject({ phase: 'Promoting', targetToken: 'u1', fromToken: 'u0' });
  });

  it('brings the old primary back online when the Job fails', async () => {
    const s = setup({ job: done('Failed') });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    const unfence = s.created().find((j) => j.metadata?.name === 'db-0-fencing');
    expect(unfence?.spec?.template.spec?.containers[0].args?.[0]).toContain('prp_online_mode prp_sm_normal');
    expect(s.status().switchover).toMatchObject({ phase: 'Failed', message: expect.stringContaining('db-0 stays primary') });
    expect(s.fn('patchNamespacedLease')).not.toHaveBeenCalled();
  });

  it('restarts only the old primary when the Job promoted the target in place', async () => {
    const jobPod = { metadata: { name: 'db-switchover-x' }, status: { containerStatuses: [{ state: { terminated: { exitCode: 0, message: 'inplace 41' } } }] } };
    const s = setup({ job: done('Complete'), jobPods: [jobPod] });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(s.fn('patchNamespacedLease').mock.calls[0][0].body[0].value).toBe('db-1');
    expect(s.cmData().primary).toBe('db-1.db-headless');
    expect(s.cmData().demote).toBe('db-0 u0\n');
    expect(s.fn('deleteNamespacedPod').mock.calls.map((c) => c[0].name)).toEqual(['db-0']);
    expect(s.status().switchover).toMatchObject({ phase: 'Promoting', promotedInPlace: true, message: expect.stringContaining('in place') });

    // complete once the old primary restarted; the target keeps its pod
    const promoting: SwitchoverStatus = { target: 'db-1', from: 'db-0', phase: 'Promoting', targetToken: 'u1', fromToken: 'u0', promotedInPlace: true };
    const waiting = setup({ pods: [pod('db-0', 'u0', false), pod('db-1', 'u1'), pod('db-2', 'u2')] });
    await waiting.controller.reconcile(makeCluster('db-1', { switchover: promoting }));
    expect(waiting.status().switchover.phase).toBe('Promoting');
    expect(waiting.fn('deleteNamespacedPod').mock.calls.map((c) => c[0].name)).toEqual(['db-0']);
    const finished = setup({ pods: [pod('db-0', 'new0'), pod('db-1', 'u1'), pod('db-2', 'u2')] });
    await finished.controller.reconcile(makeCluster('db-1', { switchover: promoting }));
    expect(finished.status().switchover).toMatchObject({ phase: 'Completed' });
  });

  it('counts the promotion, and warns when the in-place header took more than one round', async () => {
    const outcome = (message: string) => ({ metadata: { name: 'db-switchover-x' }, status: { containerStatuses: [{ state: { terminated: { exitCode: 0, message } } }] } });
    const value = (series: string) => Number(new RegExp(`^${series.replace(/[{}]/g, '\\$&')} (\\d+)$`, 'm').exec(metrics.render())?.[1] ?? 0);
    const inPlace = () => value('firebird_promotions_total{namespace="default",cluster="db",kind="switchover",mode="in_place"}');
    const retries = () => value('firebird_promotion_header_retries_total{namespace="default",cluster="db"}');
    const [p0, r0] = [inPlace(), retries()];
    const s = setup({ job: done('Complete'), jobPods: [outcome('inplace 41 3')] });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    const exported = metrics.render();
    expect(exported).toMatch(/firebird_promotions_total\{namespace="default",cluster="db",kind="switchover",mode="in_place"\} \d+/);
    expect(inPlace()).toBe(p0 + 1);
    expect(retries()).toBe(r0 + 2);
    const warning = s.fn('createNamespacedEvent').mock.calls.map((c) => c[0].body).find((e) => e.reason === 'PromotionHeaderRetried');
    expect(warning).toMatchObject({ type: 'Warning' });
    expect(warning.message).toBe('db-1 went online without the replication sequence written 2 time(s) before holding it (switchover, 3 rounds of full shutdown, header and online)');

    // one round, or a segment server before v0.149.0: counted, no warning, no retry
    for (const message of ['inplace 41 1', 'inplace 41']) {
      const one = setup({ job: done('Complete'), jobPods: [outcome(message)] });
      await one.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
      expect(one.fn('createNamespacedEvent').mock.calls.some((c) => c[0].body.reason === 'PromotionHeaderRetried')).toBe(false);
    }
    expect(retries()).toBe(r0 + 2);
    // not in place: counted as offline
    const offline = setup({ job: done('Complete'), jobPods: [outcome('restart ERR full shutdown failed')] });
    await offline.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(metrics.render()).toMatch(/firebird_promotions_total\{namespace="default",cluster="db",kind="switchover",mode="offline"\} [1-9]/);
  });

  it('reads the header rounds from the reply or the Job outcome', () => {
    expect(promotionRounds('OK 12 2')).toBe(2);
    expect(promotionRounds('inplace 41 3')).toBe(3);
    expect(promotionRounds('OK 12')).toBe(1);
    expect(promotionRounds('inplace 41')).toBe(1);
    expect(promotionRounds('restart ERR x')).toBeUndefined();
    expect(promotionRounds(undefined)).toBeUndefined();
  });

  it('passes the journal archive position to the Job, which promotes in place', async () => {
    const s = setup();
    await s.controller.reconcile(makeCluster('db-1', { journalArchiveSequence: 17 }));
    const env = Object.fromEntries(s.created().find((j) => j.metadata?.name === 'db-switchover')!.spec!.template.spec!.containers[0].env!.map((e) => [e.name, e.value]));
    expect(env.PROMOTE_IN_PLACE).toBe('true');
    expect(env.ARCHIVED).toBe('17');
  });

  it('never brings the old primary back when a failed Job had promoted the target', async () => {
    const segment = vi.fn().mockImplementation(async (host: string, _p: number, line: string) =>
      host.startsWith('db-1.') && line.endsWith(' POSITION') ? ['OK primary'] : ['OK 40 0 0'],
    );
    const s = setup({ job: done('Failed'), segment });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(s.created().some((j) => j.metadata?.name === 'db-0-fencing')).toBe(false);
    expect(s.fn('patchNamespacedLease').mock.calls[0][0].body[0].value).toBe('db-1');
    expect(s.status().switchover).toMatchObject({ phase: 'Promoting', promotedInPlace: true });
  });

  it('keeps the directives until both instances are ready as new pods, then completes', async () => {
    const promoting: SwitchoverStatus = { target: 'db-1', from: 'db-0', phase: 'Promoting', targetToken: 'u1', fromToken: 'u0' };
    const waiting = setup({ pods: [pod('db-0', 'u0'), pod('db-1', 'new1'), pod('db-2', 'u2')] });
    await waiting.controller.reconcile(makeCluster('db-1', { switchover: promoting }));
    expect(waiting.cmData().promote).toBe('db-1 u1\n');
    expect(waiting.cmData().primary).toBe('db-1.db-headless');
    expect(waiting.status().switchover.phase).toBe('Promoting');

    const finished = setup({ pods: [pod('db-0', 'new0'), pod('db-1', 'new1'), pod('db-2', 'u2')] });
    await finished.controller.reconcile(makeCluster('db-1', { switchover: promoting }));
    expect(finished.cmData().promote).toBe('');
    expect(finished.cmData().demote).toBe('');
    expect(finished.status().switchover).toMatchObject({ phase: 'Completed' });
  });

  it('acts on the stored switchover state, not on a stale copy of the cluster', async () => {
    // a reconcile started with an old watch copy (Stopping) after the move to Promoting was stored
    const stale = makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } });
    const stored = makeCluster('db-1', {
      switchover: { target: 'db-1', from: 'db-0', phase: 'Promoting', targetToken: 'u1', fromToken: 'u0' },
    });
    const s = setup({ stored, lease: 'db-1' });
    await s.controller.reconcile(stale);
    expect(s.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
    expect(s.cmData().promote).toBe('db-1 u1\n');
    expect(s.cmData().primary).toBe('db-1.db-headless');
  });

  it('stores each phase before acting on it', async () => {
    const s = setup({ job: done('Complete') });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    const stored = s.fn('patchNamespacedCustomObjectStatus').mock.calls.findIndex(
      (c) => c[0].body[0].path === '/status/switchover' && c[0].body[0].value.phase === 'Promoting',
    );
    expect(stored).toBeGreaterThanOrEqual(0);
    const storedOrder = s.fn('patchNamespacedCustomObjectStatus').mock.invocationCallOrder[stored];
    expect(storedOrder).toBeLessThan(s.fn('deleteNamespacedJob').mock.invocationCallOrder[0]);
    expect(storedOrder).toBeLessThan(s.fn('patchNamespacedLease').mock.invocationCallOrder[0]);
  });

  it('resumes Promoting idempotently: moves the Lease and restarts pods that still run as before', async () => {
    const promoting: SwitchoverStatus = { target: 'db-1', from: 'db-0', phase: 'Promoting', targetToken: 'u1', fromToken: 'u0' };
    // the Lease was not moved and db-0 was not restarted yet (an earlier reconcile failed midway)
    const s = setup({ pods: [pod('db-0', 'u0'), pod('db-1', 'new1'), pod('db-2', 'u2')] });
    await s.controller.reconcile(makeCluster('db-1', { switchover: promoting }));
    expect(s.fn('patchNamespacedLease')).toHaveBeenCalled();
    expect(s.fn('deleteNamespacedPod').mock.calls.map((c) => c[0].name)).toEqual(['db-0']);
  });

  it('only considers instance pods, not Job pods of the cluster', async () => {
    const jobPod = { ...pod('db-switchover-abcde', 'j1', false) };
    const s = setup({ job: done('Complete'), pods: [pod('db-0', 'u0'), pod('db-1', 'u1'), pod('db-2', 'u2'), jobPod] });
    await s.controller.reconcile(makeCluster('db-1', { switchover: { target: 'db-1', from: 'db-0', phase: 'Stopping' } }));
    expect(s.cmData().reseed).toBe('');
    expect(s.fn('listNamespacedPod').mock.calls[0][0].labelSelector).toContain('app.kubernetes.io/component=database');
  });

  it('needs replication', async () => {
    const s = setup();
    const cluster = makeCluster('db-1');
    cluster.spec.replication = { enabled: false };
    await s.controller.reconcile(cluster);
    expect(s.created().some((j) => j.metadata?.name === 'db-switchover')).toBe(false);
  });

  it('runs the agent\'s switchover with the cluster ConfigMap', () => {
    const job = buildSwitchoverJob(makeCluster(), { from: 'db-0', target: 'db-2', replicas: [] });
    expect(job.spec?.backoffLimit).toBe(0);
    expect(job.spec?.template.spec?.containers[0].command).toEqual(['/opt/fb-agent/fb-agent', 'switchover']);
    expect(job.spec?.template.spec?.initContainers?.map((c) => c.name)).toEqual(['agent-install']);
    expect(job.spec?.template.spec?.volumes).toEqual([
      { name: 'cluster-config', configMap: { name: 'db-config' } },
      { name: 'fb-agent', emptyDir: {} },
    ]);
  });
});

describe.runIf(agentBin)('set-repl-seq', () => {

  // header page: pag_type 1, page size at 16, ODS version at 18 (Firebird flag 0x8000), then
  // hdr_end and the clumps: at 66 and from 128 in ODS 13, at 36 and from 148 in ODS 14
  const LAYOUT: Record<number, [number, number]> = { 13: [66, 128], 14: [36, 148] };
  const header = (clumps: Buffer, ods = 13) => {
    const [endAt, start] = LAYOUT[ods] ?? [66, 128];
    const page = Buffer.alloc(8192);
    page[0] = 1;
    page.writeUInt16LE(8192, 16);
    page.writeUInt16LE(0x8000 | ods, 18);
    clumps.copy(page, start);
    page.writeUInt16LE(start + clumps.length, endAt);
    page[start + clumps.length] = 0;
    return page;
  };

  it('adds the replication sequence clump after the existing ones', () => {
    const dir = mkdtempSync(join(tmpdir(), 'fb-seq-'));
    const guid = Buffer.concat([Buffer.from([10, 16]), Buffer.alloc(16, 0xab)]);
    const db = join(dir, 'db.fdb');
    writeFileSync(db, Buffer.concat([header(guid), Buffer.alloc(8192)]));

    execFileSync(...agent(['set-repl-seq'], [db, '63']), { stdio: 'pipe' });
    const page = readFileSync(db);
    expect(page.readUInt16LE(66)).toBe(128 + 18 + 10);
    expect(page.subarray(128, 146)).toEqual(guid);
    expect(page[146]).toBe(11);
    expect(page[147]).toBe(8);
    expect(page.readBigUInt64LE(148)).toBe(63n);
    expect(page[156]).toBe(0);
    expect(page.length).toBe(16384);

    // an existing clump is replaced in place
    execFileSync(...agent(['set-repl-seq'], [db, '64']), { stdio: 'pipe' });
    const again = readFileSync(db);
    expect(again.readUInt16LE(66)).toBe(156);
    expect(again.readBigUInt64LE(148)).toBe(64n);
  });

  it('uses the ODS 14 (Firebird 6) header layout', () => {
    const dir = mkdtempSync(join(tmpdir(), 'fb-seq-'));
    const db = join(dir, 'db.fdb');
    writeFileSync(db, header(Buffer.alloc(0), 14));
    execFileSync(...agent(['set-repl-seq'], [db, '7']), { stdio: 'pipe' });
    const page = readFileSync(db);
    expect(page.readUInt16LE(36)).toBe(148 + 10);
    expect([page[148], page[149]]).toEqual([11, 8]);
    expect(page.readBigUInt64LE(150)).toBe(7n);
    expect(page[158]).toBe(0);
    // the ODS 13 fields are left alone (in ODS 14 they hold transaction counters)
    expect(page.readUInt16LE(66)).toBe(0);
    expect(page.subarray(128, 148)).toEqual(Buffer.alloc(20));
  });

  it('refuses an unknown on-disk structure, and files that are not a database header', () => {
    const dir = mkdtempSync(join(tmpdir(), 'fb-seq-'));
    const future = join(dir, 'future.fdb');
    writeFileSync(future, header(Buffer.alloc(0), 15));
    const r = spawnSync(...agent(['set-repl-seq'], [future, '1']), { encoding: 'utf8' });
    expect(r.status).not.toBe(0);
    expect(r.stderr).toContain('unsupported on-disk structure 15');
    expect(readFileSync(future)).toEqual(header(Buffer.alloc(0), 15));
  });

  it('refuses files that are not a database header', () => {
    const dir = mkdtempSync(join(tmpdir(), 'fb-seq-'));
    const bogus = join(dir, 'x');
    writeFileSync(bogus, Buffer.alloc(8192));
    expect(spawnSync(...agent(['set-repl-seq'], [bogus, '1'])).status).not.toBe(0);
  });
});

describe.runIf(agentBin)('switchover with Firebird 6', () => {

  it('reads the final sequence through the segment server when header statistics are refused', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'fb-sw6-'));
    // Firebird 6 answers header statistics of a database in full shutdown with an error
    const fbsvcmgr = join(dir, 'fbsvcmgr');
    writeFileSync(fbsvcmgr, '#!/bin/sh\necho "$*" >> "$(dirname "$0")/calls"\necho "database /var/lib/firebird/data/mydb.fdb shutdown"\nexit 1\n');
    chmodSync(fbsvcmgr, 0o755);
    const requests: string[] = [];
    const server = fakeSegmentServer((request, sock) => {
      const cmd = request.split(' ')[0];
      requests.push(cmd);
      if (cmd === 'HEADER') sock.end('OK 53\n');
      else if (cmd === 'LIST') sock.end('mydb.fdb_GUID.journal-000000053\n.\n');
      else if (cmd === 'POSITION') sock.end('OK 53 0 0\n');
      else sock.end('ERR unknown\n');
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    const out = await new Promise<{ code: number | null; text: string }>((resolve) => {
      const child = spawn(...agent(['switchover']), {
        env: {
          ...process.env,
          PATH: `${dir}:${process.env.PATH}`,
          OLD_PRIMARY: '127.0.0.1',
          TARGET: '127.0.0.1',
          DATABASE_PATH: '/var/lib/firebird/data/mydb.fdb',
          ISC_PASSWORD: 'tok',
          SEGMENT_PORT: String(port),
          TIMEOUT_SECONDS: '10',
        },
      });
      let text = '';
      child.stdout.on('data', (d) => (text += d));
      child.stderr.on('data', (d) => (text += d));
      child.on('exit', (code) => resolve({ code, text }));
    });
    server.close();
    expect(out.code).toBe(0);
    // already in full shutdown: no second shutdown request
    expect(out.text).toContain('127.0.0.1 already shut down');
    expect(readFileSync(join(dir, 'calls'), 'utf8')).not.toContain('action_properties');
    expect(out.text).toContain('final replication sequence of 127.0.0.1: 53');
    expect(out.text).toContain('switchover ready: promote 127.0.0.1 after segment 53');
    expect(requests).toEqual(['HEADER', 'POSITION']);
  });

  it('waits for the clients of the old primary up to the switchover delay before stopping writes', { timeout: 30000 }, async () => {
    // the stub isql answers the attachment count query with the counts given, one per call (the
    // last one repeating): [2, 1, 0] clients leaving, [1] a client that stays
    const run = async (delay: string | undefined, counts: number[] = [1]) => {
      const dir = mkdtempSync(join(tmpdir(), 'fb-swd-'));
      // online before the shutdown, so step 1 runs it; the shutdown requests are recorded
      const fbsvcmgr = join(dir, 'fbsvcmgr');
      writeFileSync(fbsvcmgr, '#!/bin/sh\necho "$*" >> "$(dirname "$0")/calls"\ncase "$*" in *action_properties*) exit 0 ;; esac\necho "Attributes force write"\necho "Replication sequence: 53"\n');
      chmodSync(fbsvcmgr, 0o755);
      const isql = join(dir, 'isql');
      // the query arrives on stdin: a $ sign eaten by the shell (MON$ATTACHMENTS) is a failed statement
      writeFileSync(
        isql,
        `#!/bin/sh\n# the switchover Job counts the remote attachments: "$@" is -q <host:database>, the query on stdin\necho "$*" >> "$(dirname "$0")/isql-calls"\nsql=$(cat)\ncase "$sql" in *'FROM MON$ATTACHMENTS WHERE MON$SYSTEM_FLAG = 0'*"NOT STARTING WITH '127.'"*) ;; *) echo "Statement failed, SQLSTATE = 42000"; echo "$sql"; exit 1 ;; esac\nn=$(cat "$(dirname "$0")/isql-calls" | wc -l)\nset -- ${counts.join(' ')}\nwhile [ $# -gt 1 ] && [ "$n" -gt 1 ]; do shift; n=$((n - 1)); done\necho "remote=$1"\n`,
      );
      chmodSync(isql, 0o755);
      const server = fakeSegmentServer((request, sock) => sock.end(request === 'POSITION' ? 'OK 53 0 0\n' : 'ERR unknown\n'), 'tok');
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      const out = await new Promise<{ code: number | null; text: string }>((resolve) => {
        const child = spawn(...agent(['switchover']), {
          env: {
            ...process.env,
            PATH: `${dir}:${process.env.PATH}`,
            OLD_PRIMARY: '127.0.0.1',
            TARGET: '127.0.0.1',
            DATABASE_PATH: '/var/lib/firebird/data/mydb.fdb',
            ISC_PASSWORD: 'tok',
            SEGMENT_PORT: String((server.address() as { port: number }).port),
            TIMEOUT_SECONDS: '10',
            SWITCHOVER_POLL_SECONDS: '1',
            ...(delay !== undefined ? { SWITCHOVER_DELAY_SECONDS: delay } : {}),
          },
        });
        let text = '';
        child.stdout.on('data', (d) => (text += d));
        child.stderr.on('data', (d) => (text += d));
        child.on('exit', (code) => resolve({ code, text }));
      });
      server.close();
      const isqlCalls = (() => { try { return readFileSync(join(dir, 'isql-calls'), 'utf8'); } catch { return ''; } })();
      return { ...out, calls: readFileSync(join(dir, 'calls'), 'utf8'), isqlCalls };
    };
    // a client that stays: the whole delay, then it is disconnected
    const stays = await run('3');
    expect(stays.code).toBe(0);
    expect(stays.isqlCalls).toContain('-q 127.0.0.1:/var/lib/firebird/data/mydb.fdb');
    expect(stays.text).not.toContain('cannot count');
    expect(stays.calls.trim().split('\n').filter((c) => c.includes('action_properties'))).toEqual([expect.stringContaining('prp_shutdown_mode prp_sm_full prp_force_shutdown 0')]);
    expect(stays.text).toContain('stopping writes on 127.0.0.1: its clients have up to 3s to finish');
    expect(stays.text).toMatch(/1 client\(s\) attached to 127\.0\.0\.1, waiting \(\ds left\)/);
    expect(stays.text).toContain('1 client(s) still attached to 127.0.0.1 after 3s: disconnecting them');
    expect(stays.text).toMatch(/writes stopped: 127\.0\.0\.1 is in full shutdown after [34]s \(1 client\(s\) disconnected\)/);
    expect(stays.text).toContain('switchover ready: promote 127.0.0.1 after segment 53');
    // the clients leave: writes stop as soon as none is attached, well within the delay
    const leave = await run('30', [2, 1, 0]);
    expect(leave.code).toBe(0);
    expect(leave.text).toContain('2 client(s) attached to 127.0.0.1, waiting');
    expect(leave.text).toContain('no client attached to 127.0.0.1');
    expect(leave.text).toMatch(/writes stopped: 127\.0\.0\.1 is in full shutdown after [0-4]s \(its clients disconnected by themselves\)/);
    expect(leave.calls).toContain('prp_force_shutdown 0');
    // unset, or not a number: at once, as before, without counting anything
    for (const value of [undefined, 'soon']) {
      const immediate = await run(value);
      expect(immediate.code).toBe(0);
      expect(immediate.isqlCalls).toBe('');
      expect(immediate.calls).toContain('prp_force_shutdown 0');
      expect(immediate.text).not.toContain('clients have up to');
      expect(immediate.text).toContain('writes stopped: 127.0.0.1 is in full shutdown\n');
    }
  });

  it('stops, waits for and promotes the declarative databases with the cluster database', async () => {
    const run = async (salesPromote: string) => {
      const dir = mkdtempSync(join(tmpdir(), 'fb-swd-'));
      const fbsvcmgr = join(dir, 'fbsvcmgr');
      // writes stopped on every database (prp_shutdown_mode), each read back at its own sequence
      writeFileSync(
        fbsvcmgr,
        '#!/bin/sh\necho "$*" >> "$(dirname "$0")/calls"\ncase "$*" in *action_properties*) exit 0 ;; esac\n' +
          'case "$*" in *sales.fdb*) seq=8 ;; *) seq=53 ;; esac\necho "Attributes force write"\necho "Replication sequence: $seq"\n',
      );
      chmodSync(fbsvcmgr, 0o755);
      const requests: string[] = [];
      const server = fakeSegmentServer((request, sock) => {
        requests.push(request);
        if (request === 'POSITION') sock.end('OK 53 0 0\n');
        else if (request === 'DB sales.fdb POSITION') sock.end('OK 8 0 0\n');
        else if (request.startsWith('PROMOTE ')) sock.end('OK 53 1\n');
        else if (request === 'DB sales.fdb PROMOTE none') sock.end(`${salesPromote}\n`);
        else sock.end('ERR unknown\n');
      }, 'tok');
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      const code = await new Promise<number | null>((resolve) => {
        const child = spawn(...agent(['switchover']), {
          env: {
            ...process.env,
            PATH: `${dir}:${process.env.PATH}`,
            OLD_PRIMARY: '127.0.0.1',
            TARGET: '127.0.0.1',
            DATABASE_PATH: '/var/lib/firebird/data/mydb.fdb',
            DATABASES: 'sales.fdb',
            ISC_PASSWORD: 'tok',
            SEGMENT_PORT: String((server.address() as { port: number }).port),
            TIMEOUT_SECONDS: '10',
            PROMOTE_IN_PLACE: 'true',
            ARCHIVED: '50',
            RESULT_FILE: join(dir, 'result'),
          },
        });
        child.on('exit', resolve);
      });
      server.close();
      const calls = readFileSync(join(dir, 'calls'), 'utf8');
      return { code, requests, calls, result: readFileSync(join(dir, 'result'), 'utf8') };
    };
    const promoted = await run('OK 8 1');
    expect(promoted).toMatchObject({ code: 0, result: 'inplace 53 1' });
    expect(promoted.requests).toEqual(['POSITION', 'DB sales.fdb POSITION', 'PROMOTE 50', 'DB sales.fdb PROMOTE none']);
    const shutdowns = promoted.calls.split('\n').filter((c) => c.includes('action_properties'));
    expect(shutdowns).toEqual([expect.stringContaining('/var/lib/firebird/data/mydb.fdb'), expect.stringContaining('/var/lib/firebird/data/sales.fdb')]);
    // a declarative database not promoted in place: the target is restarted, and promoted offline
    expect(await run('ERR cannot shut down')).toMatchObject({ code: 0, result: 'restart sales.fdb: ERR cannot shut down' });
  });

  it('promotes the target in place and reports it, or reports why not', async () => {
    const run = async (promoteReply: string) => {
      const dir = mkdtempSync(join(tmpdir(), 'fb-swp-'));
      const fbsvcmgr = join(dir, 'fbsvcmgr');
      writeFileSync(fbsvcmgr, '#!/bin/sh\necho "Attributes force write, full shutdown"\necho "Replication sequence: 53"\n');
      chmodSync(fbsvcmgr, 0o755);
      const requests: string[] = [];
      const server = fakeSegmentServer((request, sock) => {
        requests.push(request);
        if (request === 'POSITION') sock.end('OK 53 0 0\n');
        else if (request.startsWith('PROMOTE ')) sock.end(`${promoteReply}\n`);
        else sock.end('ERR unknown\n');
      }, 'tok');
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      const code = await new Promise<number | null>((resolve) => {
        const child = spawn(...agent(['switchover']), {
          env: {
            ...process.env,
            PATH: `${dir}:${process.env.PATH}`,
            OLD_PRIMARY: '127.0.0.1',
            TARGET: '127.0.0.1',
            DATABASE_PATH: '/var/lib/firebird/data/mydb.fdb',
            ISC_PASSWORD: 'tok',
            SEGMENT_PORT: String((server.address() as { port: number }).port),
            TIMEOUT_SECONDS: '10',
            PROMOTE_IN_PLACE: 'true',
            ARCHIVED: '50',
            RESULT_FILE: join(dir, 'result'),
          },
        });
        child.on('exit', resolve);
      });
      server.close();
      return { code, requests, result: readFileSync(join(dir, 'result'), 'utf8') };
    };
    const promoted = await run('OK 53 1');
    expect(promoted).toMatchObject({ code: 0, result: 'inplace 53 1' });
    // the header took two rounds; a segment server before v0.149.0 (or promoted already) gives none
    expect(await run('OK 53 2')).toMatchObject({ code: 0, result: 'inplace 53 2' });
    expect(await run('OK 53')).toMatchObject({ code: 0, result: 'inplace 53 1' });
    expect(promoted.requests).toEqual(['POSITION', 'PROMOTE 50']);
    // a failed promotion still lets the operator promote the target offline
    expect(await run('ERR full shutdown failed')).toMatchObject({ code: 0, result: 'restart ERR full shutdown failed' });
  });
});
