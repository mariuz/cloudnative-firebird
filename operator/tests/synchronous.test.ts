import { describe, it, expect, vi } from 'vitest';
import { KubeConfig, V1Job, V1Pod } from '@kubernetes/client-node';
import { FirebirdClusterController } from '../src/controllers/firebirdcluster.controller';
import { validateClusterSpec } from '../src/utils/validation';
import { FirebirdCluster, SynchronousStatus } from '../src/types';
import {
  attachedStandbys,
  buildSyncStandbyJob,
  failureDomain,
  failureDomainKeys,
  planSynchronous,
  rebalanceMove,
  rebalanceWindowStart,
  SyncPlanInput,
  synchronousMembers,
  synchronousNumber,
  syncUnsupportedReason,
  failoverQuorumStandbys,
} from '../src/utils/synchronous';
import { buildReplicationConf } from '../src/utils/replication';
import { REPLICATION_LAG_ANNOTATION } from '../src/utils/routing';

const makeCluster = (replication: object = {}, instances = 3): FirebirdCluster => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdCluster',
  metadata: { name: 'db', namespace: 'default', uid: 'c' },
  spec: { instances, storage: { size: '1Gi' }, replication: { enabled: true, mode: 'sync', ...replication } },
});

/** lag: the replication-lag-seconds annotation, null for none (not measured) */
const pod = (name: string, ready = true, lag: string | null = '0'): V1Pod => ({
  metadata: { name, uid: `uid-${name}`, annotations: lag === null ? {} : { [REPLICATION_LAG_ANNOTATION]: lag } },
  status: { phase: 'Running', conditions: [{ type: 'Ready', status: ready ? 'True' : 'False' }] },
});

const now = Date.parse('2026-10-03T10:00:00Z');
const ago = (s: number) => new Date(now - s * 1000).toISOString();
// a status written before v0.61.0 (no standbys list): read as the one standby attached
const attached: SynchronousStatus = { standby: 'db-1', primary: 'db-0', phase: 'Attached', time: ago(600) };
/** what the operator stores for it */
const kept: SynchronousStatus = { ...attached, standbys: ['db-1'] };
const done = (type: 'Complete' | 'Failed'): V1Job => ({ status: { conditions: [{ type, status: 'True' }] } });

const plan = (over: Partial<SyncPlanInput> = {}) =>
  planSynchronous({
    cluster: makeCluster(),
    primaryPod: 'db-0',
    pods: [pod('db-0'), pod('db-1'), pod('db-2')],
    fenced: [],
    reseeding: [],
    now,
    ...over,
  });

describe('planSynchronous: attaching', () => {
  it('attaches the lowest-ordinal ready replica that has caught up', () => {
    const step = plan({ pods: [pod('db-0'), pod('db-1', true, '120'), pod('db-2', true, '1')] });
    expect(step).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2', status: { phase: 'Attaching', primary: 'db-0', standby: 'db-2' } });
    expect(plan()).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-1' });
  });

  it('attaches nothing without a candidate, a ready primary, or while busy', () => {
    // unmeasured lag, not ready, fenced, being re-seeded, scaled away
    expect(plan({ pods: [pod('db-0'), pod('db-1', true, null), pod('db-2', false)] }).kind).toBe('none');
    expect(plan({ fenced: ['db-1', 'db-2'] }).kind).toBe('none');
    expect(plan({ reseeding: ['db-1', 'db-2'] }).kind).toBe('none');
    expect(plan({ cluster: makeCluster({}, 1) }).kind).toBe('none');
    expect(plan({ pods: [pod('db-0', false), pod('db-1'), pod('db-2')] }).kind).toBe('none');
    expect(plan({ fenced: ['db-0'] }).kind).toBe('none');
    expect(plan({ busy: 'a switchover is requested' }).kind).toBe('none');
    // asynchronous mode
    expect(plan({ cluster: makeCluster({ mode: 'async' }) })).toEqual({ kind: 'none', status: undefined });
  });

  it('retries a failed attach after a minute', () => {
    const failed: SynchronousStatus = { ...attached, phase: 'Failed', time: ago(10) };
    expect(plan({ status: failed })).toEqual({ kind: 'none', status: { ...failed, standbys: [] } });
    expect(plan({ status: { ...failed, time: ago(61) } }).kind).toBe('start');
  });

  it('records the Job outcome', () => {
    const attaching: SynchronousStatus = { ...attached, phase: 'Attaching', time: ago(5) };
    expect(plan({ status: attaching, job: {} })).toEqual({ kind: 'none', status: attaching });
    expect(plan({ status: attaching, job: done('Complete'), jobOutcome: 'attached' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Attached', standby: 'db-1', primary: 'db-0' },
      event: 'SyncStandbyAttached',
    });
    // since v0.85.0 the Job reports how long writes were stopped on a second line
    expect(plan({ status: attaching, job: done('Complete'), jobOutcome: 'attached\npaused 3s\n' }).status.message).toBe(
      'db-1 is a synchronous standby of db-0 (writes paused 3s)',
    );
    expect(plan({ status: attaching, job: done('Failed'), jobOutcome: 'failed clean\npaused 2s' })).toMatchObject({ reseed: undefined });
    // undone cleanly: nothing to re-seed; otherwise (or unknown) the standby is re-seeded
    expect(plan({ status: attaching, job: done('Failed'), jobOutcome: 'failed clean' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Failed' },
      reseed: undefined,
      event: 'SyncStandbyFailed',
    });
    expect(plan({ status: attaching, job: done('Failed'), jobOutcome: 'failed' })).toMatchObject({ reseed: 'db-1' });
    expect(plan({ status: attaching, job: done('Failed') })).toMatchObject({ reseed: 'db-1' });
    // a failed detach leaves the standby attached (the primary may still replicate to it): retried a minute later
    const failedDetach = plan({ status: { ...attaching, phase: 'Detaching' }, job: done('Failed') });
    expect(failedDetach).toMatchObject({ kind: 'finished', status: { phase: 'Attached', retryAfter: new Date(now + 60_000).toISOString() } });
    const retrying = failedDetach.kind === 'finished' ? failedDetach.status : attached;
    expect(plan({ status: retrying, fenced: ['db-1'] }).kind).toBe('none');
    const retry = plan({ status: retrying, fenced: ['db-1'], now: now + 61_000 });
    expect(retry).toMatchObject({ kind: 'start', action: 'detach' });
    expect(retry.kind === 'start' && retry.status.retryAfter).toBeUndefined();
    expect(plan({ status: attaching })).toMatchObject({ kind: 'finished', status: { phase: 'Failed' } });
  });
});

describe('planSynchronous: failure domains (podFailureDomainKeys, nodeFailureDomainKeys)', () => {
  const zones = (primary: string | undefined, ...replicas: Array<string | undefined>) =>
    Object.fromEntries([['db-0', primary], ...replicas.map((z, i) => [`db-${i + 1}`, z])]);

  it("attaches a standby outside the primary's failure domain first, the lowest ordinal there", () => {
    const pods = [pod('db-0'), pod('db-1'), pod('db-2'), pod('db-3')];
    const cluster = makeCluster({ synchronous: { nodeFailureDomainKeys: ['topology.kubernetes.io/zone'] } }, 4);
    const step = plan({ cluster, pods, failureDomains: zones('a', 'a', 'b', 'c') });
    expect(step).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2' });
    expect(step.kind === 'start' && step.status.message).toBe('attaching db-2 as a synchronous standby (failure domain b; the primary\'s a)');
  });

  it('falls back to the usual choice when no ready replica is outside it, or a domain is unknown', () => {
    const cluster = makeCluster({ synchronous: { podFailureDomainKeys: ['zone'] } });
    // every replica in the primary's zone: still a standby, said so
    const same = plan({ cluster, failureDomains: zones('a', 'a', 'a') });
    expect(same).toMatchObject({ kind: 'start', standby: 'db-1' });
    expect(same.kind === 'start' && same.status.message).toContain('no ready replica outside the primary\'s failure domain a');
    // the other zone's replica is not ready, or has not caught up
    expect(plan({ cluster, pods: [pod('db-0'), pod('db-1'), pod('db-2', false)], failureDomains: zones('a', 'a', 'b') })).toMatchObject({ standby: 'db-1' });
    expect(plan({ cluster, pods: [pod('db-0'), pod('db-1'), pod('db-2', true, '120')], failureDomains: zones('a', 'a', 'b') })).toMatchObject({ standby: 'db-1' });
    // a replica without the label is not taken for another domain; a primary without it: no preference
    expect(plan({ cluster, failureDomains: zones('a', undefined, 'b') })).toMatchObject({ standby: 'db-2' });
    expect(plan({ cluster, failureDomains: zones('a', 'a', undefined) })).toMatchObject({ standby: 'db-1' });
    const unknown = plan({ cluster, failureDomains: zones(undefined, 'a', 'b') });
    expect(unknown).toMatchObject({ standby: 'db-1' });
    expect(unknown.kind === 'start' && unknown.status.message).toContain('the primary\'s failure domain is not known');
    // without keys, nothing changes
    expect(plan({ failureDomains: undefined })).toMatchObject({ standby: 'db-1', status: { message: 'attaching db-1 as a synchronous standby' } });
  });

  it("takes the second standby outside the primary's domain too (synchronous.number 2)", () => {
    const cluster = makeCluster({ synchronous: { number: 2, podFailureDomainKeys: ['zone'] } }, 4);
    const pods = [pod('db-0'), pod('db-1'), pod('db-2'), pod('db-3')];
    const one: SynchronousStatus = { standby: 'db-2', primary: 'db-0', standbys: ['db-2'], phase: 'Attached', time: ago(600) };
    expect(plan({ cluster, pods, status: one, failureDomains: zones('a', 'a', 'b', 'c') })).toMatchObject({ kind: 'start', standby: 'db-3' });
  });

  it('reads a failure domain from every key, and the keys from the spec', () => {
    expect(failureDomain({ zone: 'a', rack: '7' }, ['zone', 'rack'])).toBe('a,7');
    expect(failureDomain({ zone: 'a' }, ['zone', 'rack'])).toBeUndefined();
    expect(failureDomain({ zone: '' }, ['zone'])).toBeUndefined();
    expect(failureDomain(undefined, ['zone'])).toBeUndefined();
    expect(failureDomainKeys(makeCluster({ synchronous: { nodeFailureDomainKeys: ['topology.kubernetes.io/zone'] } }))).toEqual({ keys: ['topology.kubernetes.io/zone'], node: true });
    expect(failureDomainKeys(makeCluster({ synchronous: { podFailureDomainKeys: ['zone'] } }))).toEqual({ keys: ['zone'], node: false });
    expect(failureDomainKeys(makeCluster())).toBeUndefined();
  });
});

describe('planSynchronous: rebalancing standbys (synchronous.rebalance)', () => {
  const zones = (primary: string | undefined, ...replicas: Array<string | undefined>) =>
    Object.fromEntries([['db-0', primary], ...replicas.map((z, i) => [`db-${i + 1}`, z])]);
  // the window opens at 10:00 (now) for an hour
  const rebalancing = (rebalance: object = { schedule: '0 10 * * *' }) =>
    makeCluster({ synchronous: { nodeFailureDomainKeys: ['topology.kubernetes.io/zone'], rebalance } });
  // db-1 attached in the primary's zone a, db-2 in zone b ready to take over
  const inA: SynchronousStatus = { standby: 'db-1', primary: 'db-0', standbys: ['db-1'], phase: 'Attached', time: ago(600) };

  it('opens a window at each time of the schedule for windowMinutes', () => {
    expect(rebalanceWindowStart(rebalancing(), now)?.toISOString()).toBe('2026-10-03T10:00:00.000Z');
    expect(rebalanceWindowStart(rebalancing(), now + 59 * 60_000)?.toISOString()).toBe('2026-10-03T10:00:00.000Z');
    expect(rebalanceWindowStart(rebalancing(), now + 61 * 60_000)).toBeUndefined();
    expect(rebalanceWindowStart(rebalancing({ schedule: '0 10 * * *', windowMinutes: 5 }), now + 6 * 60_000)).toBeUndefined();
    expect(rebalanceWindowStart(rebalancing({ schedule: '0 3 * * *' }), now)).toBeUndefined();
    // without failure domain keys, never
    expect(rebalanceWindowStart(makeCluster({ synchronous: { rebalance: { schedule: '* * * * *' } } }), now)).toBeUndefined();
  });

  it("replaces a standby in the primary's failure domain: the replacement attached first, then it detached", () => {
    const cluster = rebalancing();
    const failureDomains = zones('a', 'a', 'b');
    const start = plan({ cluster, status: inA, failureDomains });
    expect(start).toMatchObject({
      kind: 'start',
      action: 'attach',
      standby: 'db-2',
      status: { phase: 'Attaching', standbys: ['db-1'], rebalance: { replacing: 'db-1', by: 'db-2', time: ago(0) } },
    });
    expect(start.kind === 'start' && start.status.message).toBe(
      "attaching db-2 (failure domain b) to replace db-1 as a synchronous standby: db-1 shares the primary's failure domain a (synchronous.rebalance)",
    );
    const attaching = start.kind === 'start' ? start.status : inA;
    // attached: both standbys, then the replaced one detached (not the highest ordinal)
    const attachedBoth = plan({ cluster, status: attaching, job: done('Complete'), jobOutcome: 'attached', failureDomains });
    expect(attachedBoth).toMatchObject({ kind: 'finished', status: { phase: 'Attached', standbys: ['db-1', 'db-2'] } });
    const both = attachedBoth.kind === 'finished' ? attachedBoth.status : inA;
    const detach = plan({ cluster, status: both, failureDomains });
    expect(detach).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1', status: { phase: 'Detaching', standbys: ['db-1', 'db-2'] } });
    expect(detach.kind === 'start' && detach.status.message).toBe('detaching db-1: replaced by db-2 in failure domain b (synchronous.rebalance)');
    // the window closing does not stop a move under way
    expect(plan({ cluster, status: both, failureDomains, now: now + 3 * 3600_000 })).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    const detaching = detach.kind === 'start' ? detach.status : inA;
    const detached = plan({ cluster, status: detaching, job: done('Complete'), jobOutcome: 'detached', failureDomains });
    expect(detached).toMatchObject({ kind: 'finished', status: { phase: 'Attached', standbys: ['db-2'] } });
    // the finished move is dropped with the detach itself
    expect(detached.status?.rebalance).toBeUndefined();
    // over: the rebalance is dropped, and nothing else moves
    const after = detached.kind === 'finished' ? detached.status : inA;
    const settled = plan({ cluster, status: after, failureDomains });
    expect(settled).toMatchObject({ kind: 'none', status: { standbys: ['db-2'] } });
    expect(settled.status?.rebalance).toBeUndefined();
  });

  it('moves nothing outside a window, without a replica elsewhere, or with a standby already elsewhere', () => {
    const failureDomains = zones('a', 'a', 'b');
    expect(plan({ cluster: rebalancing({ schedule: '0 3 * * *' }), status: inA, failureDomains })).toEqual({ kind: 'none', status: inA });
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains: zones('a', 'a', 'a') })).toEqual({ kind: 'none', status: inA });
    expect(plan({ cluster: rebalancing(), status: inA, pods: [pod('db-0'), pod('db-1'), pod('db-2', false)], failureDomains })).toEqual({ kind: 'none', status: inA });
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains: zones('a', 'b', 'c') })).toEqual({ kind: 'none', status: inA });
    // a primary without a failure domain, or a replacement without one
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains: zones(undefined, 'a', 'b') })).toEqual({ kind: 'none', status: inA });
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains: zones('a', 'a', undefined) })).toEqual({ kind: 'none', status: inA });
    // not during a rolling update, a switchover, or right after a failed attach
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains, rollingTarget: 'db-2' })).toMatchObject({ kind: 'none' });
    expect(plan({ cluster: rebalancing(), status: inA, failureDomains, busy: 'a switchover is in progress' })).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    const failed: SynchronousStatus = { ...inA, phase: 'Failed', time: ago(10) };
    expect(plan({ cluster: rebalancing(), status: failed, failureDomains })).toEqual({ kind: 'none', status: failed });
  });

  it('replaces a standby without a failure domain, the highest ordinal first', () => {
    const cluster = makeCluster({ synchronous: { number: 2, podFailureDomainKeys: ['zone'], rebalance: { schedule: '0 10 * * *' } } }, 4);
    const pods = [pod('db-0'), pod('db-1'), pod('db-2'), pod('db-3')];
    const two: SynchronousStatus = { standby: 'db-2', primary: 'db-0', standbys: ['db-1', 'db-2'], phase: 'Attached', time: ago(600) };
    const input = { cluster, pods, status: two, failureDomains: zones('a', 'a', undefined, 'b'), fenced: [], reseeding: [], primaryPod: 'db-0', now };
    expect(rebalanceMove(input, ['db-1', 'db-2'])).toEqual({ replacing: 'db-2', by: 'db-3' });
    const step = plan({ ...input });
    expect(step).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-3', status: { rebalance: { replacing: 'db-2', by: 'db-3' } } });
    expect(step.kind === 'start' && step.status.message).toContain('db-2 has no failure domain');
  });

  it('drops a rebalance whose replacement failed to attach, and tries again a minute later', () => {
    const cluster = rebalancing();
    const failureDomains = zones('a', 'a', 'b');
    const start = plan({ cluster, status: inA, failureDomains });
    const attaching = start.kind === 'start' ? start.status : inA;
    const failed = plan({ cluster, status: attaching, job: done('Failed'), jobOutcome: 'failed clean', failureDomains });
    expect(failed).toMatchObject({ kind: 'finished', status: { phase: 'Failed', standbys: ['db-1'] } });
    expect(failed.status?.rebalance).toBeUndefined();
    const failedStatus = failed.kind === 'finished' ? failed.status : inA;
    const waiting = plan({ cluster, status: failedStatus, failureDomains });
    expect(waiting.kind).toBe('none');
    expect(waiting.status?.rebalance).toBeUndefined();
    expect(plan({ cluster, status: failedStatus, failureDomains, now: now + 61_000 })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2' });
  });

  it('validates the rebalance settings', () => {
    const spec = (synchronous: object) => ({ ...makeCluster({ synchronous }) });
    expect(() => validateClusterSpec(spec({ nodeFailureDomainKeys: ['zone'], rebalance: { schedule: '0 3 * * *', windowMinutes: 30 } }))).not.toThrow();
    expect(() => validateClusterSpec(spec({ rebalance: { schedule: '0 3 * * *' } }))).toThrow('needs podFailureDomainKeys or nodeFailureDomainKeys');
    expect(() => validateClusterSpec(spec({ podFailureDomainKeys: ['zone'], rebalance: {} }))).toThrow('rebalance.schedule is required');
    expect(() => validateClusterSpec(spec({ podFailureDomainKeys: ['zone'], rebalance: { schedule: '0 25 * * *' } }))).toThrow('Invalid replication synchronous.rebalance.schedule');
    expect(() => validateClusterSpec(spec({ podFailureDomainKeys: ['zone'], rebalance: { schedule: '0 3 * * *', windowMinutes: 0 } }))).toThrow('windowMinutes');
  });
});

describe('failure domains in the controller', () => {
  const controllerWith = (readNode: ReturnType<typeof vi.fn>) => {
    const kubeConfig = new KubeConfig();
    vi.spyOn(kubeConfig, 'makeApiClient').mockReturnValue(new Proxy({}, { get: (_t, p: string) => (p === 'readNode' ? readNode : vi.fn()) }) as never);
    return new FirebirdClusterController(kubeConfig) as unknown as {
      failureDomains(c: FirebirdCluster, pods: V1Pod[], log: { warn: () => void }): Promise<Record<string, string | undefined> | undefined>;
    };
  };
  const placed = (name: string, node?: string, labels: Record<string, string> = {}): V1Pod => ({ ...pod(name), metadata: { ...pod(name).metadata, labels }, spec: { containers: [], nodeName: node } });
  const log = { warn: vi.fn() };

  it('reads each node once for nodeFailureDomainKeys; a pod not scheduled, or a node it cannot read, has none', async () => {
    const zoneOf: Record<string, string> = { n1: 'a', n2: 'b' };
    const readNode = vi.fn().mockImplementation(async ({ name }: { name: string }) => {
      if (!zoneOf[name]) throw Object.assign(new Error('forbidden'), { code: 403 });
      return { metadata: { labels: { 'topology.kubernetes.io/zone': zoneOf[name] } } };
    });
    const cluster = makeCluster({ synchronous: { nodeFailureDomainKeys: ['topology.kubernetes.io/zone'] } }, 5);
    const domains = await controllerWith(readNode).failureDomains(
      cluster,
      [placed('db-0', 'n1'), placed('db-1', 'n1'), placed('db-2', 'n2'), placed('db-3'), placed('db-4', 'n9')],
      log,
    );
    expect(domains).toEqual({ 'db-0': 'a', 'db-1': 'a', 'db-2': 'b', 'db-3': undefined, 'db-4': undefined });
    expect(readNode.mock.calls.map((c) => c[0].name)).toEqual(['n1', 'n2', 'n9']);
  });

  it("reads the pods' labels for podFailureDomainKeys, and nothing without keys", async () => {
    const readNode = vi.fn();
    const cluster = makeCluster({ synchronous: { podFailureDomainKeys: ['zone'] } });
    const domains = await controllerWith(readNode).failureDomains(cluster, [placed('db-0', 'n1', { zone: 'a' }), placed('db-1', 'n1', { zone: 'b' }), placed('db-2', 'n2')], log);
    expect(domains).toEqual({ 'db-0': 'a', 'db-1': 'b', 'db-2': undefined });
    expect(readNode).not.toHaveBeenCalled();
    expect(await controllerWith(readNode).failureDomains(makeCluster(), [placed('db-0', 'n1')], log)).toBeUndefined();
  });

  it('refuses both kinds of keys, and keys that are not label keys', () => {
    expect(() => validateClusterSpec(makeCluster({ synchronous: { podFailureDomainKeys: ['zone'], nodeFailureDomainKeys: ['topology.kubernetes.io/zone'] } }))).toThrow(
      'set at most one of podFailureDomainKeys and nodeFailureDomainKeys',
    );
    for (const keys of [[], ['has space'], ['/zone'], ['a/b/c']]) {
      expect(() => validateClusterSpec(makeCluster({ synchronous: { nodeFailureDomainKeys: keys } })), JSON.stringify(keys)).toThrow('must list label keys');
    }
    expect(() => validateClusterSpec(makeCluster({ synchronous: { nodeFailureDomainKeys: ['topology.kubernetes.io/zone', 'kubernetes.io/hostname'] } }))).not.toThrow();
  });
});

describe('planSynchronous: attached', () => {
  it('keeps the standby attached while nothing calls for a detach', () => {
    expect(plan({ status: attached })).toEqual({ kind: 'none', status: kept });
    expect(plan({ status: kept })).toEqual({ kind: 'none', status: kept });
    // a primary restart keeps its standby
    expect(plan({ status: kept, pods: [pod('db-0', false), pod('db-1'), pod('db-2')] })).toEqual({ kind: 'none', status: kept });
  });

  it.each([
    ['synchronous replication is turned off', { cluster: makeCluster({ mode: 'async' }) }, 'synchronous replication is off'],
    ['the standby is scaled away', { cluster: makeCluster({}, 1) }, 'being removed'],
    ['the standby is fenced', { fenced: ['db-1'] }, 'fenced'],
    ['the standby is to be re-seeded', { reseeding: ['db-1'] }, 're-seeded'],
    ['a switchover is requested', { busy: 'a switchover is requested' }, 'a switchover is requested'],
  ])('detaches the standby when %s', (_what, over, reason) => {
    const step = plan({ status: attached, ...over });
    expect(step).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1', status: { phase: 'Detaching' } });
    expect(step.kind === 'start' && step.status.message).toContain(reason);
  });

  it('with dataDurability required, keeps a standby that is not ready (writes wait for it)', () => {
    const down = [pod('db-0'), pod('db-1', false), pod('db-2')];
    // the time a status before v0.61.0 recorded is kept, per standby
    const step = plan({ status: { ...attached, unavailableSince: ago(3600) }, pods: down });
    expect(step).toMatchObject({ kind: 'none', status: { phase: 'Attached', unavailable: { 'db-1': ago(3600) } } });
    expect(step.status?.unavailableSince).toBeUndefined();
  });

  it('with dataDurability preferred, detaches a standby unavailable for standbyUnavailableSeconds', () => {
    const cluster = makeCluster({ synchronous: { dataDurability: 'preferred', standbyUnavailableSeconds: 20 } });
    const down = [pod('db-0'), pod('db-1', false), pod('db-2')];
    // just went down: the time is recorded
    expect(plan({ cluster, status: kept, pods: down })).toMatchObject({ kind: 'none', status: { unavailable: { 'db-1': ago(0) } } });
    expect(plan({ cluster, status: { ...kept, unavailable: { 'db-1': ago(10) } }, pods: down }).kind).toBe('none');
    const step = plan({ cluster, status: { ...kept, unavailable: { 'db-1': ago(25) } }, pods: down });
    expect(step).toMatchObject({ kind: 'start', action: 'detach' });
    expect(step.kind === 'start' && step.status.message).toContain('has not been ready for 25s');
    // back in time: forgotten
    expect(plan({ cluster, status: { ...kept, unavailable: { 'db-1': ago(10) } } })).toEqual({ kind: 'none', status: kept });
  });

  it('records a detach, and re-seeds a standby that could not be reached', () => {
    const detaching: SynchronousStatus = { ...attached, phase: 'Detaching', time: ago(5) };
    expect(plan({ status: detaching, job: done('Complete'), jobOutcome: 'detached\n' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Detached' },
      reseed: undefined,
    });
    expect(plan({ status: detaching, job: done('Complete'), jobOutcome: 'detached unreachable' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Detached' },
      reseed: 'db-1',
    });
  });

  it('forgets a standby attached to a former primary (failover)', () => {
    expect(plan({ status: attached, primaryPod: 'db-1', pods: [pod('db-0', false), pod('db-1'), pod('db-2')] })).toMatchObject({
      kind: 'start',
      action: 'attach',
      standby: 'db-2',
      status: { primary: 'db-1' },
    });
  });
});

describe('planSynchronous: rolling updates', () => {
  it('hands the standby over to another replica before the rolling update restarts it', () => {
    const step = plan({ status: attached, rollingTarget: 'db-1' });
    expect(step).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    expect(step.kind === 'start' && step.status.message).toContain('restarted by the rolling update');
    // then attaches the other replica, never the one about to be restarted
    const detached: SynchronousStatus = { ...attached, phase: 'Detached', time: ago(1) };
    expect(plan({ status: detached, rollingTarget: 'db-1' })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2' });
    expect(plan({ rollingTarget: 'db-1' })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2' });
    // a standby that is not restarted next stays
    expect(plan({ status: attached, rollingTarget: 'db-2' })).toEqual({ kind: 'none', status: kept });
  });

  it('with dataDurability required and no other replica, restarts the standby attached', () => {
    const pods = [pod('db-0'), pod('db-1')];
    expect(plan({ cluster: makeCluster({}, 2), pods, status: attached, rollingTarget: 'db-1' })).toEqual({ kind: 'none', status: kept });
    // another replica that has not caught up cannot take over
    const lagging = [pod('db-0'), pod('db-1'), pod('db-2', true, '300')];
    expect(plan({ pods: lagging, status: attached, rollingTarget: 'db-1' })).toEqual({ kind: 'none', status: kept });
  });

  it('with dataDurability required and detachForUpdates, detaches the only standby before its restart', () => {
    const cluster = makeCluster({ synchronous: { detachForUpdates: true } }, 2);
    const pods = [pod('db-0'), pod('db-1')];
    expect(plan({ cluster, pods, status: attached, rollingTarget: 'db-1' })).toMatchObject({
      kind: 'start',
      action: 'detach',
      standby: 'db-1',
    });
    // attached again once restarted; a standby that is not restarted next stays, and one that is
    // only unavailable still holds writes (required)
    expect(plan({ cluster, pods, status: { ...attached, phase: 'Detached' } })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-1' });
    expect(plan({ cluster, pods, status: attached })).toEqual({ kind: 'none', status: kept });
    expect(plan({ cluster, pods: [pod('db-0'), pod('db-1', false)], status: attached }).kind).toBe('none');
    // another replica ready to take over: still a handover
    const three = makeCluster({ synchronous: { detachForUpdates: true } });
    expect(plan({ cluster: three, status: attached, rollingTarget: 'db-1' })).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
  });

  it('with dataDurability preferred, detaches the standby before its restart', () => {
    const cluster = makeCluster({ synchronous: { dataDurability: 'preferred' } }, 2);
    const pods = [pod('db-0'), pod('db-1')];
    expect(plan({ cluster, pods, status: attached, rollingTarget: 'db-1' })).toMatchObject({ kind: 'start', action: 'detach' });
    // and attaches nothing until it was restarted
    expect(plan({ cluster, pods, status: { ...attached, phase: 'Detached' }, rollingTarget: 'db-1' }).kind).toBe('none');
    expect(plan({ cluster, pods, status: { ...attached, phase: 'Detached' } })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-1' });
  });
});

describe('planSynchronous: several standbys (synchronous.number)', () => {
  const two = makeCluster({ synchronous: { number: 2 } });
  const one: SynchronousStatus = { standby: 'db-1', primary: 'db-0', standbys: ['db-1'], phase: 'Attached', time: ago(600) };
  const both: SynchronousStatus = { ...one, standby: 'db-2', standbys: ['db-1', 'db-2'] };

  it('attaches standbys one at a time up to the number', () => {
    expect(plan({ cluster: two })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-1', status: { standbys: [] } });
    const second = plan({ cluster: two, status: one });
    expect(second).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2', status: { phase: 'Attaching', standbys: ['db-1'] } });
    const attaching = second.kind === 'start' ? second.status : one;
    expect(plan({ cluster: two, status: attaching, job: done('Complete'), jobOutcome: 'attached' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Attached', standby: 'db-2', standbys: ['db-1', 'db-2'] },
    });
    expect(plan({ cluster: two, status: both })).toEqual({ kind: 'none', status: both });
    // a failed attach of the second leaves the first attached, retried a minute later
    const failed = plan({ cluster: two, status: attaching, job: done('Failed'), jobOutcome: 'failed clean' });
    expect(failed).toMatchObject({ kind: 'finished', status: { phase: 'Failed', standbys: ['db-1'] } });
    const failedStatus = failed.kind === 'finished' ? failed.status : one;
    expect(plan({ cluster: two, status: failedStatus })).toEqual({ kind: 'none', status: failedStatus });
    expect(plan({ cluster: two, status: failedStatus, now: now + 61_000 })).toMatchObject({ kind: 'start', action: 'attach', standby: 'db-2' });
  });

  it('detaches the standby that needs it, keeping the others', () => {
    const step = plan({ cluster: two, status: both, fenced: ['db-2'] });
    expect(step).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-2', status: { phase: 'Detaching', standbys: ['db-1', 'db-2'] } });
    const detaching = step.kind === 'start' ? step.status : both;
    expect(plan({ cluster: two, status: detaching, job: done('Complete'), jobOutcome: 'detached' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Attached', standbys: ['db-1'] },
    });
    // the last one: Detached
    const last: SynchronousStatus = { ...one, standby: 'db-1', phase: 'Detaching' };
    expect(plan({ cluster: two, status: last, job: done('Complete'), jobOutcome: 'detached' })).toMatchObject({
      kind: 'finished',
      status: { phase: 'Detached', standbys: [] },
    });
  });

  it('detaches the highest ordinal when the number is lowered', () => {
    const step = plan({ cluster: makeCluster({ synchronous: { number: 1 } }), status: both });
    expect(step).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-2' });
    expect(step.kind === 'start' && step.status.message).toContain('more synchronous standbys than synchronous.number (1)');
  });

  it('tracks each standby\'s unavailability on its own', () => {
    const pods = [pod('db-0'), pod('db-1'), pod('db-2', false)];
    expect(plan({ cluster: two, status: both, pods })).toMatchObject({ kind: 'none', status: { unavailable: { 'db-2': ago(0) } } });
    const preferred = makeCluster({ synchronous: { number: 2, dataDurability: 'preferred', standbyUnavailableSeconds: 20 } });
    expect(plan({ cluster: preferred, status: { ...both, unavailable: { 'db-2': ago(30) } }, pods })).toMatchObject({
      kind: 'start',
      action: 'detach',
      standby: 'db-2',
    });
  });

  it('builds the Job with the standbys that stay attached', () => {
    const env = (others: string[]) =>
      Object.fromEntries(buildSyncStandbyJob(two, 'attach', 'db-0', 'db-2', others).spec!.template.spec!.containers[0].env!.map((e) => [e.name, e.value]));
    expect(env(['db-1']).OTHERS).toBe('db-1.db-headless');
    expect(env([]).OTHERS).toBe('');
  });

  it('reads the standbys of statuses written before v0.61.0', () => {
    expect(attachedStandbys(attached)).toEqual(['db-1']);
    expect(attachedStandbys({ ...attached, phase: 'Detaching' })).toEqual(['db-1']);
    expect(attachedStandbys({ ...attached, phase: 'Attaching' })).toEqual([]);
    expect(synchronousMembers({ ...attached, phase: 'Attaching' })).toEqual(['db-1']);
    expect(synchronousMembers({ ...both, standby: 'db-3', phase: 'Attaching' })).toEqual(['db-1', 'db-2', 'db-3']);
    expect(synchronousNumber(makeCluster({ synchronous: { number: 5 } }))).toBe(2);
  });
});

describe('planSynchronous: replacing an unavailable standby (synchronous.replaceUnavailable)', () => {
  const replacing = (over: object = {}) =>
    makeCluster({ synchronous: { number: 2, replaceUnavailable: true, standbyUnavailableSeconds: 20, ...over } }, 4);
  const both: SynchronousStatus = { standby: 'db-2', primary: 'db-0', standbys: ['db-1', 'db-2'], phase: 'Attached', time: ago(600) };
  const pods = [pod('db-0'), pod('db-1', false), pod('db-2'), pod('db-3')];

  it('replaces a standby not ready for standbyUnavailableSeconds by a ready replica, in one Job', () => {
    const cluster = replacing();
    // not yet: commits wait, as with required
    expect(plan({ cluster, pods, status: { ...both, unavailable: { 'db-1': ago(10) } } }).kind).toBe('none');
    const step = plan({ cluster, pods, status: { ...both, unavailable: { 'db-1': ago(25) } } });
    expect(step).toMatchObject({
      kind: 'start',
      action: 'replace',
      standby: 'db-3',
      status: { phase: 'Attaching', standby: 'db-3', replacing: 'db-1', standbys: ['db-1', 'db-2'] },
    });
    expect(step.kind === 'start' && step.status.message).toBe(
      'replacing db-1, not ready for 25s, by db-3 as a synchronous standby (synchronous.replaceUnavailable)',
    );
    const status = step.kind === 'start' ? step.status : both;
    // the replaced standby is no longer attached; it continues from the journal, or is re-seeded
    const replaced = plan({ cluster, pods, status, job: done('Complete'), jobOutcome: 'replaced\npaused 2s' });
    expect(replaced).toMatchObject({ kind: 'finished', event: 'SyncStandbyReplaced', reseed: undefined, status: { phase: 'Attached', standby: 'db-3', standbys: ['db-2', 'db-3'] } });
    expect(replaced.kind === 'finished' && replaced.status.replacing).toBeUndefined();
    expect(replaced.kind === 'finished' && replaced.status.message).toBe(
      'db-3 replaced db-1 as a synchronous standby of db-0; db-1 continues from the journal (writes paused 2s)',
    );
    expect(plan({ cluster, pods, status, job: done('Complete'), jobOutcome: 'replaced unreachable' })).toMatchObject({
      kind: 'finished',
      reseed: 'db-1',
      status: { standbys: ['db-2', 'db-3'] },
    });
  });

  it('keeps the replaced standby attached when the Job fails, re-seeding the replacement unless it failed clean', () => {
    const cluster = replacing();
    const status: SynchronousStatus = { ...both, standby: 'db-3', phase: 'Attaching', replacing: 'db-1', time: ago(5) };
    const clean = plan({ cluster, pods, status, job: done('Failed'), jobOutcome: 'failed clean' });
    expect(clean).toMatchObject({ kind: 'finished', reseed: undefined, status: { phase: 'Failed', standbys: ['db-1', 'db-2'] } });
    expect(clean.kind === 'finished' && clean.status.message).toBe('replacing db-1 by db-3 failed (see the Job logs)');
    expect(clean.kind === 'finished' && clean.status.replacing).toBeUndefined();
    expect(plan({ cluster, pods, status, job: done('Failed'), jobOutcome: 'failed' })).toMatchObject({ kind: 'finished', reseed: 'db-3' });
    // retried a minute later
    const failed = clean.kind === 'finished' ? { ...clean.status, unavailable: { 'db-1': ago(60) } } : both;
    expect(plan({ cluster, pods, status: failed }).kind).toBe('none');
    expect(plan({ cluster, pods, status: failed, now: now + 61_000 })).toMatchObject({ kind: 'start', action: 'replace', standby: 'db-3' });
  });

  it('without a replica to take its place: required waits, preferred detaches', () => {
    const noSpare = [pod('db-0'), pod('db-1', false), pod('db-2'), pod('db-3', true, '120')];
    const status = { ...both, unavailable: { 'db-1': ago(25) } };
    expect(plan({ cluster: replacing(), pods: noSpare, status }).kind).toBe('none');
    expect(plan({ cluster: replacing({ dataDurability: 'preferred' }), pods: noSpare, status })).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    // preferred with a replica: replaced rather than detached
    expect(plan({ cluster: replacing({ dataDurability: 'preferred' }), pods, status })).toMatchObject({ kind: 'start', action: 'replace', standby: 'db-3' });
    // off: required keeps waiting even with a replica
    const off = makeCluster({ synchronous: { number: 2, standbyUnavailableSeconds: 20 } }, 4);
    expect(plan({ cluster: off, pods, status }).kind).toBe('none');
  });

  it('detaches rather than replaces a standby for another reason, and replaces nothing while busy', () => {
    const cluster = replacing();
    const status = { ...both, unavailable: { 'db-1': ago(25) } };
    expect(plan({ cluster, pods, status, fenced: ['db-1'] })).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    expect(plan({ cluster, pods, status, busy: 'switchover in progress' })).toMatchObject({ kind: 'start', action: 'detach' });
    expect(plan({ cluster, pods, status, attachBlocked: 'not yet' }).kind).toBe('none');
  });

  it("prefers a replacement outside the primary's failure domain", () => {
    const cluster = replacing({ nodeFailureDomainKeys: ['topology.kubernetes.io/zone'] });
    const five = [...pods, pod('db-4')];
    const failureDomains = { 'db-0': 'a', 'db-1': 'b', 'db-2': 'b', 'db-3': 'a', 'db-4': 'c' };
    const step = plan({ cluster: { ...cluster, spec: { ...cluster.spec, instances: 5 } }, pods: five, failureDomains, status: { ...both, unavailable: { 'db-1': ago(25) } } });
    expect(step).toMatchObject({ kind: 'start', action: 'replace', standby: 'db-4', status: { replacing: 'db-1' } });
    expect(step.kind === 'start' && step.status.message).toContain("(failure domain c; the primary's a)");
  });

  it('builds the Job with the standby it replaces, left out of the standbys that stay', () => {
    const job = buildSyncStandbyJob(replacing(), 'replace', 'db-0', 'db-3', ['db-2'], 'db-1');
    const env = Object.fromEntries(job.spec!.template.spec!.containers[0].env!.map((e) => [e.name, e.value]));
    expect(env).toMatchObject({ ACTION: 'replace', STANDBY: 'db-3.db-headless', OTHERS: 'db-2.db-headless', REPLACING: 'db-1.db-headless' });
    expect(job.metadata?.annotations?.['firebird.cloudnative-firebird.io/sync-replacing']).toBe('db-1');
    expect(buildSyncStandbyJob(replacing(), 'attach', 'db-0', 'db-3').spec!.template.spec!.containers[0].env!.some((e) => e.name === 'REPLACING')).toBe(false);
  });

  it('validates replaceUnavailable: a replica beyond the standbys is needed', () => {
    const spec = (sync: object, instances: number) => makeCluster({ synchronous: sync }, instances);
    expect(() => validateClusterSpec(spec({ replaceUnavailable: true }, 3))).not.toThrow();
    expect(() => validateClusterSpec(spec({ replaceUnavailable: true }, 2))).toThrow('needs at least 3 instances');
    expect(() => validateClusterSpec(spec({ number: 2, replaceUnavailable: true }, 3))).toThrow('needs at least 4 instances');
    expect(() => validateClusterSpec(spec({ number: 2, replaceUnavailable: false }, 3))).not.toThrow();
    expect(() => validateClusterSpec(spec({ replaceUnavailable: 'yes' }, 3))).toThrow('must be true or false');
  });

  it('validates failoverQuorum, and lists the standbys a failover waits for', () => {
    const spec = (sync: object) => makeCluster({ synchronous: sync }, 3);
    expect(() => validateClusterSpec(spec({ failoverQuorum: true }))).not.toThrow();
    expect(() => validateClusterSpec(spec({ failoverQuorum: 'yes' }))).toThrow('synchronous.failoverQuorum must be true or false');
    const status = { standby: 'db-2', primary: 'db-0', standbys: ['db-1', 'db-2'], phase: 'Attached' as const, time: '' };
    expect(failoverQuorumStandbys(spec({ failoverQuorum: true }), status)).toEqual(['db-1', 'db-2']);
    expect(failoverQuorumStandbys(spec({ failoverQuorum: true }), { ...status, phase: 'Detaching' })).toEqual(['db-1']);
    expect(failoverQuorumStandbys(spec({}), status)).toEqual([]);
    expect(failoverQuorumStandbys(spec({ failoverQuorum: true }), undefined)).toEqual([]);
  });
});

describe('planSynchronous on Firebird 4', () => {
  const reason = syncUnsupportedReason('4.0.7')!;

  it('names the engines that commit without an unreachable sync_replica', () => {
    expect(reason).toContain('Firebird 4.0.7 commits while a synchronous replica is unreachable');
    expect(syncUnsupportedReason('5.0.4')).toBeUndefined();
    expect(syncUnsupportedReason('6.0.0')).toBeUndefined();
    expect(syncUnsupportedReason(undefined)).toBeUndefined();
  });

  it('attaches nothing until the primary\'s version is known, keeping attached standbys', () => {
    const blocked = "the primary's Firebird version is not known yet";
    expect(plan({ attachBlocked: blocked }).kind).toBe('none');
    expect(plan({ attachBlocked: blocked, status: kept })).toEqual({ kind: 'none', status: kept });
  });

  it('attaches nothing, detaches an attached standby, and says why', () => {
    const none = plan({ unsupported: reason });
    expect(none).toMatchObject({ kind: 'none', status: { phase: 'Failed', primary: 'db-0', standbys: [], message: reason } });
    // the time stays while the reason does
    const stored = none.status!;
    expect(plan({ unsupported: reason, status: stored, now: now + 600_000 })).toEqual({ kind: 'none', status: stored });
    const step = plan({ unsupported: reason, status: kept });
    expect(step).toMatchObject({ kind: 'start', action: 'detach', standby: 'db-1' });
    expect(step.kind === 'start' && step.status.message).toContain('Firebird 4.0.7');
  });
});

describe('buildSyncStandbyJob', () => {
  it('runs the agent\'s sync-standby against the primary and the standby', () => {
    const job = buildSyncStandbyJob(makeCluster(), 'attach', 'db-0', 'db-1');
    expect(job.metadata?.name).toBe('db-sync-standby');
    const c = job.spec!.template.spec!.containers[0];
    expect(c.command).toEqual(['/opt/fb-agent/fb-agent', 'sync-standby']);
    const env = Object.fromEntries(c.env!.map((e) => [e.name, e.value]));
    expect(env).toMatchObject({ ACTION: 'attach', PRIMARY: 'db-0.db-headless', STANDBY: 'db-1.db-headless', DATABASE_PATH: '/var/lib/firebird/data/mydb.fdb' });
  });
});

describe('replication.conf for synchronous replication', () => {
  it('includes the sync_replica file, and makes replication errors fail the commit in mode sync', () => {
    const sync = buildReplicationConf(makeCluster(), '/var/lib/firebird/data/db.fdb', '/var/lib/firebird/data');
    expect(sync).toContain('    include /var/lib/firebird/data/replication/sync.conf\n}');
    expect(sync).toContain('report_errors = true');
    expect(sync).toContain('disable_on_error = false');
    const async = buildReplicationConf(makeCluster({ mode: 'async' }), '/var/lib/firebird/data/db.fdb', '/var/lib/firebird/data');
    expect(async).toContain('include /var/lib/firebird/data/replication/sync.conf');
    expect(async).not.toContain('report_errors');
  });
});
