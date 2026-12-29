import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { KubeConfig, BatchV1Api, CoordinationV1Api, CoreV1Api, CustomObjectsApi, V1Job, V1Pod } from '@kubernetes/client-node';
import { FirebirdBackupController } from '../src/controllers/backup.controller';
import { buildRestoreDrillJob, parseRestoreDrillOutcome, restoreDrillJobName, RESTORE_DRILL_LABEL } from '../src/utils/backup';
import { validateScheduledBackupSpec } from '../src/utils/validation';
import { EventRecorder } from '../src/utils/events';
import { metrics } from '../src/utils/metrics';
import { FirebirdCluster, FirebirdScheduledBackup } from '../src/types';

const makeCluster = (overrides: Partial<FirebirdCluster['spec']> = {}): FirebirdCluster => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdCluster',
  metadata: { name: 'test-cluster', namespace: 'default', uid: 'cluster-uid' },
  spec: { instances: 2, storage: { size: '1Gi' }, ...overrides },
});

const s3 = { bucket: 'bkt', prefix: 'fb/', secretRef: { name: 's3-creds' }, endpoint: 'http://minio:9000' };

const makeScheduled = (spec: Partial<FirebirdScheduledBackup['spec']> = {}, status?: FirebirdScheduledBackup['status']): FirebirdScheduledBackup => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdScheduledBackup',
  metadata: { name: 'nightly', namespace: 'default', uid: 'sb-uid', creationTimestamp: new Date('2026-01-01T00:00:00Z') },
  spec: { clusterName: 'test-cluster', schedule: '0 2 * * *', restoreDrill: { schedule: '* * * * *' }, ...spec },
  ...(status ? { status } : {}),
});

describe('restore drill Jobs', () => {
  const at = new Date('2026-03-01T04:05:00Z');

  it('names the Job after the schedule and the drill time, within 63 characters', () => {
    expect(restoreDrillJobName('nightly', at)).toBe('drill-nightly-202603010405');
    const long = restoreDrillJobName('a'.repeat(80), at);
    expect(long.length).toBeLessThanOrEqual(63);
    expect(long).toMatch(/^drill-a+-[0-9a-f]{8}-202603010405$/);
    expect(restoreDrillJobName('a'.repeat(80), at)).toBe(long);
    expect(restoreDrillJobName(`${'a'.repeat(79)}b`, at)).not.toBe(long);
  });

  it('fetches the newest backup of the series from the object store and restores it in its own pod', () => {
    const job = buildRestoreDrillJob(makeScheduled({ s3 }), makeCluster(), at, 'test-cluster-1');
    expect(job.metadata!.name).toBe('drill-nightly-202603010405');
    expect(job.metadata!.labels).toMatchObject({ [RESTORE_DRILL_LABEL]: 'nightly', 'app.kubernetes.io/component': 'restore-drill' });
    expect(job.metadata!.ownerReferences![0]).toMatchObject({ kind: 'FirebirdScheduledBackup', name: 'nightly', uid: 'sb-uid' });
    expect(job.spec!.backoffLimit).toBe(0);
    expect(job.spec!.ttlSecondsAfterFinished).toBe(7 * 24 * 3600);
    const pod = job.spec!.template.spec!;
    expect(pod.restartPolicy).toBe('Never');
    const fetch = pod.initContainers!.find((c) => c.name === 'fetch')!;
    const script = fetch.args![0];
    // only the schedule's own logical backups, newest by timestamp
    expect(script).toContain("'^backup-nightly-[0-9]{8}T[0-9]{6}Z[.]fbk$'");
    expect(script).toContain('sort | tail -n 1');
    expect(script).toContain("printf 'failed - no backup of %s in %s' 'nightly' 's3://bkt/fb/'");
    // the newest name, as the shell variable
    expect(script).toContain('objects get "$f" "/work/$f"');
    const drill = pod.containers.find((c) => c.name === 'drill')!;
    expect(drill.args![0]).toContain('gbak -c');
    expect(drill.args![0]).toContain('gfix -v -full');
    expect(drill.args![0]).toContain("printf 'ok %s %s %s'");
    // nothing runs on the instances: no segment server for an object store drill
    expect(fetch.env?.find((e) => e.name === 'SEGMENT_PORT')).toBeUndefined();
  });

  it('copies a server-side backup from the primary', () => {
    const job = buildRestoreDrillJob(makeScheduled(), makeCluster(), at, 'test-cluster-1');
    const fetch = job.spec!.template.spec!.initContainers!.find((c) => c.name === 'fetch')!;
    expect(fetch.args![0]).toMatch(/ list > .*\/all/);
    expect(fetch.args![0]).toContain(' get "$f"');
    expect(fetch.env?.find((e) => e.name === 'SEGMENT_PORT')).toBeDefined();
    expect(fetch.env?.find((e) => e.name === 'FIREBIRD_HOST')?.value).toContain('test-cluster-1');
    expect(fetch.args![0]).toContain('/var/lib/firebird/data of the primary');
  });

  it('fetches a physical backup with the files it builds on, and restores the chain', () => {
    const job = buildRestoreDrillJob(makeScheduled({ s3, type: 'physical', level: 2 }), makeCluster(), at, 'test-cluster-1', {
      series: ['weekly', 'test-cluster'],
      files: [{ name: 'nbackup-l0-base.nbk', at: '2026-02-01T10:11:12.000Z' }],
    });
    const pod = job.spec!.template.spec!;
    const fetch = pod.initContainers!.find((c) => c.name === 'fetch')!;
    expect(fetch.args![0]).toMatch(/^set -eu\nlist_backups\(\) \{ .*objects list ''; \}\nget_backup\(\) \{ .*objects get "\$1" "\$2"; \}\n/);
    const env = Object.fromEntries(fetch.env!.map((e) => [e.name, e.value]));
    expect(env).toMatchObject({
      SERIES: 'nightly',
      LEVEL: '2',
      WHERE: 's3://bkt/fb/',
      SERIES_KNOWN: 'weekly test-cluster',
      FILES_KNOWN: 'nbackup-l0-base.nbk@20260201T101112Z',
    });
    // the store's own environment is still there
    expect(Object.values(env)).toContain('bkt');
    const drill = pod.containers[0].args![0];
    expect(drill).toContain('nbackup -R "$v" "/work/chain/0.nbk" "/work/chain/1.nbk" "/work/chain/2.nbk"');
    expect(drill).toContain('gfix -replica none "$v"');
    expect(drill).toContain('gfix -v -full');
    expect(drill).not.toContain('gbak');
    // a server-side one, level 0: from the primary
    const server = buildRestoreDrillJob(makeScheduled({ type: 'physical' }), makeCluster(), at, 'test-cluster-1').spec!.template.spec!;
    const copy = server.initContainers!.find((c) => c.name === 'fetch')!;
    expect(copy.args![0]).toMatch(/backup-file get "\$1" "\$2"; \}/);
    expect(copy.env!.map((e) => e.name)).toEqual(expect.arrayContaining(['SEGMENT_PORT', 'LEVEL']));
    expect(server.containers[0].args![0]).toContain('nbackup -R "$v" "/work/chain/0.nbk" 2>&1');
  });

  it('parses the outcome written to the termination log', () => {
    expect(parseRestoreDrillOutcome('ok c.nbk 3 4096 a.nbk,b.nbk')).toEqual({
      ok: true,
      backup: 'c.nbk',
      durationSeconds: 3,
      restoredBytes: 4096,
      baseBackups: ['a.nbk', 'b.nbk'],
    });
    // a level 0
    expect(parseRestoreDrillOutcome('ok c.nbk 3 4096 ')).toEqual({ ok: true, backup: 'c.nbk', durationSeconds: 3, restoredBytes: 4096 });
    expect(parseRestoreDrillOutcome('ok backup-nightly-20260301T020000Z.fbk 12 4194304')).toEqual({
      ok: true,
      backup: 'backup-nightly-20260301T020000Z.fbk',
      durationSeconds: 12,
      restoredBytes: 4194304,
    });
    expect(parseRestoreDrillOutcome('failed backup-nightly-20260301T020000Z.fbk does not validate')).toEqual({
      ok: false,
      backup: 'backup-nightly-20260301T020000Z.fbk',
      reason: 'does not validate',
    });
    expect(parseRestoreDrillOutcome("failed - no backup of 'nightly' in 's3://bkt/'")).toEqual({
      ok: false,
      backup: undefined,
      reason: "no backup of 'nightly' in 's3://bkt/'",
    });
    expect(parseRestoreDrillOutcome('something else')).toBeUndefined();
    expect(parseRestoreDrillOutcome(undefined)).toBeUndefined();
  });
});

describe('restore drill validation', () => {
  it('accepts a drill of a logical schedule', () => {
    expect(() => validateScheduledBackupSpec(makeScheduled())).not.toThrow();
    expect(() => validateScheduledBackupSpec(makeScheduled({ type: 'logical', restoreDrill: { schedule: '0 4 * * 0' } }))).not.toThrow();
  });

  it('accepts drills of physical schedules, refuses those of volume snapshots', () => {
    expect(() => validateScheduledBackupSpec(makeScheduled({ type: 'physical', level: 2 }))).not.toThrow();
    expect(() => validateScheduledBackupSpec(makeScheduled({ type: 'volumeSnapshot' }))).toThrow('logical and physical backups only');
  });

  it('refuses a missing or invalid drill schedule', () => {
    expect(() => validateScheduledBackupSpec(makeScheduled({ restoreDrill: { schedule: '' } }))).toThrow('spec.restoreDrill.schedule is required');
    expect(() => validateScheduledBackupSpec(makeScheduled({ restoreDrill: { schedule: '61 * * * *' } }))).toThrow('Invalid spec.restoreDrill.schedule');
  });
});

describe('FirebirdBackupController restore drills', () => {
  let batchApi: Record<string, ReturnType<typeof vi.fn>>;
  let customApi: Record<string, ReturnType<typeof vi.fn>>;
  let coreApi: Record<string, ReturnType<typeof vi.fn>>;
  let controller: FirebirdBackupController;
  let cluster: FirebirdCluster;
  let jobs: V1Job[];
  let pods: V1Pod[];
  let record: ReturnType<typeof vi.spyOn>;

  beforeEach(() => {
    cluster = makeCluster();
    jobs = [];
    pods = [];
    batchApi = {
      readNamespacedCronJob: vi.fn().mockRejectedValue(Object.assign(new Error('not found'), { code: 404 })),
      createNamespacedCronJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
      listNamespacedJob: vi.fn().mockImplementation(() => Promise.resolve({ items: jobs })),
      createNamespacedJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
    };
    customApi = {
      getNamespacedCustomObject: vi.fn().mockImplementation(() => Promise.resolve(cluster)),
      patchNamespacedCustomObjectStatus: vi.fn().mockResolvedValue({}),
    };
    coreApi = {
      listNamespacedPod: vi.fn().mockImplementation(() => Promise.resolve({ items: pods })),
      readNamespacedSecret: vi.fn().mockRejectedValue(Object.assign(new Error('not found'), { code: 404 })),
    };
    const coordinationApi = { readNamespacedLease: vi.fn().mockResolvedValue({ spec: { holderIdentity: 'test-cluster-1' } }) };
    const kubeConfig = new KubeConfig();
    vi.spyOn(kubeConfig, 'makeApiClient').mockImplementation((apiClass: unknown) => {
      if (apiClass === BatchV1Api) return batchApi as unknown as BatchV1Api;
      if (apiClass === CustomObjectsApi) return customApi as unknown as CustomObjectsApi;
      if (apiClass === CoordinationV1Api) return coordinationApi as unknown as CoordinationV1Api;
      if (apiClass === CoreV1Api) return coreApi as unknown as CoreV1Api;
      return {} as never;
    });
    controller = new FirebirdBackupController(kubeConfig, vi.fn().mockResolvedValue(['OK no']));
    record = vi.spyOn(EventRecorder.prototype, 'record').mockResolvedValue(undefined);
  });

  afterEach(() => record.mockRestore());

  const drillStatus = () => {
    const calls = customApi.patchNamespacedCustomObjectStatus.mock.calls;
    return calls[calls.length - 1]?.[0].body.at(-1).value.restoreDrill;
  };
  const reasons = () => record.mock.calls.map((c) => c[2]);
  const finished = (name: string, ok: boolean): V1Job => ({
    metadata: { name },
    status: {
      completionTime: new Date('2026-03-01T04:06:00Z'),
      conditions: [{ type: ok ? 'Complete' : 'Failed', status: 'True' }],
    },
  });
  const podWith = (message: string, init = false): V1Pod => ({
    status: {
      [init ? 'initContainerStatuses' : 'containerStatuses']: [
        { name: init ? 'fetch' : 'drill', state: { terminated: { exitCode: message.startsWith('ok') ? 0 : 1, message } } },
      ],
    } as V1Pod['status'],
  });

  it('starts a drill when one is due and records the next time', async () => {
    // the cluster's own backups go to the same store: no ObjectStoreOverride warning
    cluster = makeCluster({ backup: { enabled: true, s3: { ...s3, prefix: 'other/' } } } as Partial<FirebirdCluster['spec']>);
    await controller.reconcileScheduledBackup(makeScheduled({ s3 }));
    expect(batchApi.createNamespacedJob).toHaveBeenCalledTimes(1);
    const body = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
    expect(body.metadata!.name).toMatch(/^drill-nightly-\d{12}$/);
    expect(batchApi.listNamespacedJob.mock.calls[0][0].labelSelector).toBe(`${RESTORE_DRILL_LABEL}=nightly`);
    expect(reasons()).toEqual(['RestoreDrillStarted']);
    expect(drillStatus()).toEqual({
      lastJobName: body.metadata!.name,
      lastScheduleTime: expect.any(String),
      nextScheduleTime: expect.any(String),
    });
  });

  it("tells a physical drill the cluster's own backups of lower levels", async () => {
    const physical = (name: string, spec: object) => ({ metadata: { name }, spec: { clusterName: 'test-cluster', type: 'physical', ...spec } });
    const taken = (name: string, spec: object, phase = 'Completed') => ({
      ...physical(name, spec),
      status: { phase, backupFileName: `nbackup-l0-${name}.nbk`, startTime: '2026-02-01T10:11:12Z' },
    });
    customApi.listNamespacedCustomObject = vi.fn().mockImplementation(({ plural }) =>
      Promise.resolve({
        items:
          plural === 'firebirdscheduledbackups'
            ? [
                physical('weekly', { level: 0 }),
                physical('daily', { level: 1 }),
                physical('sales', { level: 0, database: 'sales' }),
                physical('theirs', { clusterName: 'other' }),
                { metadata: { name: 'logical' }, spec: { clusterName: 'test-cluster' } },
              ]
            : [taken('base', {}), taken('broken', {}, 'Failed'), taken('higher', { level: 1 })],
      }),
    );
    const env = async (spec: Partial<FirebirdScheduledBackup['spec']>) => {
      batchApi.createNamespacedJob.mockClear();
      await controller.reconcileScheduledBackup(makeScheduled({ type: 'physical', ...spec }));
      const fetch = (batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job).spec!.template.spec!.initContainers!.find((c) => c.name === 'fetch')!;
      return Object.fromEntries(fetch.env!.map((e) => [e.name, e.value]));
    };
    expect(await env({ level: 1 })).toMatchObject({ SERIES_KNOWN: 'weekly test-cluster', FILES_KNOWN: 'nbackup-l0-base.nbk@20260201T101112Z' });
    // a level 0 needs none: nothing is listed
    customApi.listNamespacedCustomObject.mockClear();
    expect(await env({})).toMatchObject({ LEVEL: '0', SERIES_KNOWN: '' });
    expect(customApi.listNamespacedCustomObject).not.toHaveBeenCalled();
  });

  it('records the files a physical backup was restored on', async () => {
    jobs = [finished('drill-nightly-202603010405', true)];
    pods = [podWith('ok nbackup-l1-nightly-20260301T020000Z.nbk 3 4096 nbackup-l0-weekly-20260228T000000Z.nbk')];
    await controller.reconcileScheduledBackup(
      makeScheduled(
        { type: 'physical', level: 1, restoreDrill: { schedule: '0 4 * * 0' } },
        { restoreDrill: { lastScheduleTime: new Date().toISOString(), lastJobName: 'drill-nightly-202603010405' } },
      ),
    );
    expect(drillStatus().lastResult).toMatchObject({
      outcome: 'Succeeded',
      baseBackups: ['nbackup-l0-weekly-20260228T000000Z.nbk'],
      message: 'nbackup-l1-nightly-20260301T020000Z.nbk on nbackup-l0-weekly-20260228T000000Z.nbk restored (4096 bytes) and validated in 3s',
    });
  });

  it('does not start a drill before its time', async () => {
    const now = new Date();
    await controller.reconcileScheduledBackup(
      makeScheduled({ restoreDrill: { schedule: '0 4 * * 0' } }, { restoreDrill: { lastScheduleTime: now.toISOString() } }),
    );
    expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    expect(drillStatus().nextScheduleTime).toMatch(/T04:00:00\.000Z$/);
  });

  it('skips a drill while the previous one is still running', async () => {
    jobs = [{ metadata: { name: 'drill-nightly-202603010405' }, status: { active: 1 } }];
    await controller.reconcileScheduledBackup(makeScheduled({}, { restoreDrill: { lastJobName: 'drill-nightly-202603010405' } }));
    expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    expect(drillStatus().lastJobName).toBe('drill-nightly-202603010405');
    expect(drillStatus().lastScheduleTime).toEqual(expect.any(String));
  });

  it('starts no drill while the schedule is suspended or the cluster hibernated', async () => {
    await controller.reconcileScheduledBackup(makeScheduled({ suspend: true }));
    cluster = makeCluster({ hibernated: true } as Partial<FirebirdCluster['spec']>);
    await controller.reconcileScheduledBackup(makeScheduled());
    expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    expect(drillStatus()).toEqual({});
  });

  it('records a successful drill once, with an event and the metrics', async () => {
    jobs = [finished('drill-nightly-202603010405', true)];
    pods = [podWith('ok backup-nightly-20260301T020000Z.fbk 7 1048576')];
    const sb = makeScheduled({ suspend: true }, { restoreDrill: { lastJobName: 'drill-nightly-202603010405' } });
    await controller.reconcileScheduledBackup(sb);
    expect(drillStatus()).toEqual({
      lastJobName: 'drill-nightly-202603010405',
      lastSuccessfulTime: '2026-03-01T04:06:00.000Z',
      lastResult: {
        jobName: 'drill-nightly-202603010405',
        time: '2026-03-01T04:06:00.000Z',
        outcome: 'Succeeded',
        backup: 'backup-nightly-20260301T020000Z.fbk',
        durationSeconds: 7,
        restoredBytes: 1048576,
        message: 'backup-nightly-20260301T020000Z.fbk restored (1048576 bytes) and validated in 7s',
      },
    });
    expect(record).toHaveBeenCalledWith(
      expect.objectContaining({ kind: 'FirebirdScheduledBackup' }),
      'Normal',
      'RestoreDrillSucceeded',
      'restore drill: backup-nightly-20260301T020000Z.fbk restored (1048576 bytes) and validated in 7s',
    );
    const lines = metrics.render().split('\n').filter((l) => l.includes('scheduled_backup="nightly"'));
    expect(lines).toContain('firebird_restore_drill_last_outcome{namespace="default",scheduled_backup="nightly",cluster="test-cluster"} 1');
    expect(lines).toContain(
      `firebird_restore_drill_last_success_timestamp_seconds{namespace="default",scheduled_backup="nightly",cluster="test-cluster"} ${Date.parse('2026-03-01T04:06:00Z') / 1000}`,
    );
    // recorded: the next reconcile leaves it be
    record.mockClear();
    await controller.reconcileScheduledBackup({ ...sb, status: { restoreDrill: drillStatus() } });
    expect(reasons()).toEqual([]);
  });

  it('records a failed drill with the reason from the termination log', async () => {
    jobs = [finished('drill-nightly-202603010405', false)];
    pods = [podWith("failed - no backup of 'nightly' in 's3://bkt/fb/'", true)];
    await controller.reconcileScheduledBackup(
      makeScheduled({ suspend: true }, { restoreDrill: { lastJobName: 'drill-nightly-202603010405', lastSuccessfulTime: '2026-02-01T04:06:00.000Z' } }),
    );
    expect(drillStatus()).toEqual({
      lastJobName: 'drill-nightly-202603010405',
      lastSuccessfulTime: '2026-02-01T04:06:00.000Z',
      lastResult: {
        jobName: 'drill-nightly-202603010405',
        time: '2026-03-01T04:06:00.000Z',
        outcome: 'Failed',
        message: "no backup of 'nightly' in 's3://bkt/fb/'",
      },
    });
    expect(record).toHaveBeenCalledWith(expect.anything(), 'Warning', 'RestoreDrillFailed', "restore drill: no backup of 'nightly' in 's3://bkt/fb/'");
    expect(metrics.render()).toContain('firebird_restore_drill_last_outcome{namespace="default",scheduled_backup="nightly",cluster="test-cluster"} 0');
  });

  it('records a failed drill whose pod left no message', async () => {
    jobs = [finished('drill-nightly-202603010405', false)];
    await controller.reconcileScheduledBackup(makeScheduled({ suspend: true }, { restoreDrill: { lastJobName: 'drill-nightly-202603010405' } }));
    expect(drillStatus().lastResult).toMatchObject({ outcome: 'Failed', message: 'the drill Job drill-nightly-202603010405 failed (see its logs)' });
  });

  it('leaves the status without restoreDrill when no drill is configured', async () => {
    await controller.reconcileScheduledBackup(makeScheduled({ restoreDrill: undefined }));
    expect(batchApi.listNamespacedJob).not.toHaveBeenCalled();
    expect(drillStatus()).toBeUndefined();
  });
});
