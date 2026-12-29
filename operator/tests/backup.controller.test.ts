import { describe, it, expect, vi, beforeEach } from 'vitest';
import { FirebirdBackupController } from '../src/controllers/backup.controller';
import { KubeConfig, BatchV1Api, CoordinationV1Api, CoreV1Api, CustomObjectsApi, V1Job } from '@kubernetes/client-node';
import { FirebirdBackup, FirebirdScheduledBackup, FirebirdRestore, FirebirdCluster } from '../src/types';
import { ValidationError } from '../src/utils/validation';
import { EventRecorder } from '../src/utils/events';

const notFound = Object.assign(new Error('not found'), { code: 404 });

const complete: V1Job = { status: { conditions: [{ type: 'Complete', status: 'True' }] } };
const failed: V1Job = { status: { conditions: [{ type: 'Failed', status: 'True' }] } };

describe('FirebirdBackupController', () => {
  let batchApi: Record<string, ReturnType<typeof vi.fn>>;
  let customApi: Record<string, ReturnType<typeof vi.fn>>;
  let coordinationApi: Record<string, ReturnType<typeof vi.fn>>;
  let coreApi: Record<string, ReturnType<typeof vi.fn>>;
  let secrets: Record<string, Record<string, string>>;
  let controller: FirebirdBackupController;
  let segment: ReturnType<typeof vi.fn>;
  let cluster: FirebirdCluster;
  let objects: Record<string, unknown>;

  beforeEach(() => {
    cluster = {
      apiVersion: 'firebird.cloudnative-firebird.io/v1',
      kind: 'FirebirdCluster',
      metadata: { name: 'test-cluster', namespace: 'default' },
      spec: { instances: 2, storage: { size: '1Gi' } },
    };
    objects = { 'firebirdclusters/test-cluster': cluster };
    batchApi = {
      readNamespacedJob: vi.fn().mockRejectedValue(notFound),
      createNamespacedJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
      readNamespacedCronJob: vi.fn().mockRejectedValue(notFound),
      createNamespacedCronJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
      patchNamespacedCronJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
    };
    customApi = {
      getNamespacedCustomObject: vi.fn().mockImplementation(({ plural, name }) => {
        const obj = objects[`${plural}/${name}`];
        return obj ? Promise.resolve(obj) : Promise.reject(notFound);
      }),
      patchNamespacedCustomObjectStatus: vi.fn().mockResolvedValue({}),
    };
    coordinationApi = {
      readNamespacedLease: vi.fn().mockResolvedValue({ spec: { holderIdentity: 'test-cluster-1' } }),
    };

    // the namespace's Secrets, by name: their labels
    secrets = {};
    coreApi = {
      readNamespacedSecret: vi.fn().mockImplementation(({ name }) =>
        secrets[name] ? Promise.resolve({ metadata: { name, labels: secrets[name] } }) : Promise.reject(notFound)),
    };
    const kubeConfig = new KubeConfig();
    vi.spyOn(kubeConfig, 'makeApiClient').mockImplementation((apiClass: unknown) => {
      if (apiClass === CoreV1Api) return coreApi as unknown as CoreV1Api;
      if (apiClass === BatchV1Api) return batchApi as unknown as BatchV1Api;
      if (apiClass === CustomObjectsApi) return customApi as unknown as CustomObjectsApi;
      if (apiClass === CoordinationV1Api) return coordinationApi as unknown as CoordinationV1Api;
      return {} as never;
    });
    // the primary's segment server: the restore target does not exist
    segment = vi.fn().mockResolvedValue(['OK no']);
    controller = new FirebirdBackupController(kubeConfig, segment);
  });

  const lastStatus = () => {
    const calls = customApi.patchNamespacedCustomObjectStatus.mock.calls;
    return calls[calls.length - 1]?.[0].body.at(-1).value;
  };

  const makeBackup = (overrides: Partial<FirebirdBackup> = {}): FirebirdBackup => ({
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdBackup',
    metadata: { name: 'test-backup', namespace: 'default' },
    spec: { clusterName: 'test-cluster', type: 'logical' },
    ...overrides,
  });

  const makeRestore = (spec: Partial<FirebirdRestore['spec']> = {}, status?: FirebirdRestore['status']): FirebirdRestore => ({
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdRestore',
    metadata: { name: 'test-restore', namespace: 'default' },
    spec: { clusterName: 'test-cluster', backupPath: 'backup-x.fbk', ...spec },
    ...(status ? { status } : {}),
  });

  describe('FirebirdBackup', () => {
    it('creates the Job against the Lease holder and reports Running until the Job finishes', async () => {
      await controller.reconcileBackup(makeBackup());

      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.metadata?.name).toBe('backup-test-backup');
      const env = job.spec?.template.spec?.containers[0].env ?? [];
      expect(env.find((e) => e.name === 'FIREBIRD_HOST')?.value).toBe('test-cluster-1.test-cluster-headless');
      expect(lastStatus()).toMatchObject({
        phase: 'Running',
        jobName: 'backup-test-backup',
        backupFileName: 'backup-test-backup.fbk',
        location: '/var/lib/firebird/data/backup-test-backup.fbk',
      });
    });

    it('reports a verified backup', async () => {
      batchApi.readNamespacedJob.mockResolvedValue(complete);
      await controller.reconcileBackup(
        makeBackup({ spec: { clusterName: 'test-cluster', verify: true }, status: { phase: 'Running' } }),
      );
      expect(lastStatus()).toMatchObject({ phase: 'Completed', verified: true });
    });

    it('marks the backup Completed when the Job completes', async () => {
      batchApi.readNamespacedJob.mockResolvedValue(complete);
      await controller.reconcileBackup(makeBackup({ status: { phase: 'Running', startTime: '2026-01-01T00:00:00.000Z' } }));

      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Completed', startTime: '2026-01-01T00:00:00.000Z' });
      expect(lastStatus().completionTime).toBeDefined();
    });

    it('marks the backup Failed when the Job fails', async () => {
      batchApi.readNamespacedJob.mockResolvedValue(failed);
      await controller.reconcileBackup(makeBackup({ status: { phase: 'Running' } }));
      expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringContaining('backup-test-backup') });
    });

    it('reports an S3 location for uploaded backups', async () => {
      const s3 = { bucket: 'b', prefix: 'p', secretRef: { name: 's' } };
      await controller.reconcileBackup(makeBackup({ spec: { clusterName: 'test-cluster', s3 } }));
      expect(lastStatus().location).toBe('s3://b/p/backup-test-backup.fbk');
    });

    describe('of a FirebirdDatabase', () => {
      const sales = (clusterName = 'test-cluster', phase = 'Ready') => ({
        apiVersion: 'firebird.cloudnative-firebird.io/v1',
        kind: 'FirebirdDatabase',
        metadata: { name: 'sales', namespace: 'default' },
        spec: { clusterName, databaseName: 'sales-2026.fdb' },
        status: { phase },
      });
      const ofSales = (status?: FirebirdBackup['status']) =>
        makeBackup({ spec: { clusterName: 'test-cluster', database: 'sales' }, ...(status ? { status } : {}) });
      const jobEnv = () => batchApi.createNamespacedJob.mock.calls[0][0].body.spec.template.spec.containers[0].env as Array<{ name: string; value?: string }>;

      it("backs up the database's file and records it", async () => {
        objects['firebirddatabases/sales'] = sales();
        await controller.reconcileBackup(ofSales());
        expect(jobEnv().find((e) => e.name === 'DATABASE_PATH')?.value).toBe('/var/lib/firebird/data/sales-2026.fdb');
        expect(lastStatus()).toMatchObject({ phase: 'Running', databasePath: '/var/lib/firebird/data/sales-2026.fdb' });
        // later reconciles keep it
        batchApi.readNamespacedJob.mockResolvedValue(complete);
        await controller.reconcileBackup(ofSales({ phase: 'Running', databasePath: '/var/lib/firebird/data/sales-2026.fdb' }));
        expect(lastStatus()).toMatchObject({ phase: 'Completed', databasePath: '/var/lib/firebird/data/sales-2026.fdb' });
      });

      it('records the database path from the Job, whatever the copy of the backup it is given', async () => {
        // a resync with a copy older than the Running write: no databasePath in its status
        const job = {
          ...complete,
          spec: { template: { spec: { containers: [{ name: 'firebird-backup', env: [{ name: 'DATABASE_PATH', value: '/var/lib/firebird/data/sales-2026.fdb' }] }] } } },
        };
        batchApi.readNamespacedJob.mockResolvedValue(job);
        await controller.reconcileBackup(ofSales({ phase: 'Running' }));
        expect(lastStatus()).toMatchObject({ phase: 'Completed', databasePath: '/var/lib/firebird/data/sales-2026.fdb' });
      });

      it('waits until the database is ready', async () => {
        objects['firebirddatabases/sales'] = sales('test-cluster', 'Creating');
        await controller.reconcileBackup(ofSales());
        expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
        expect(lastStatus()).toMatchObject({ phase: 'Pending', error: 'FirebirdDatabase sales is not ready yet (Creating)' });
      });

      it("fails for a missing database or another cluster's", async () => {
        await expect(controller.reconcileBackup(ofSales())).rejects.toThrow(ValidationError);
        expect(lastStatus()).toMatchObject({ phase: 'Failed', error: 'spec.database: FirebirdDatabase sales not found' });
        objects['firebirddatabases/sales'] = sales('other-cluster');
        await expect(controller.reconcileBackup(ofSales())).rejects.toThrow('belongs to cluster other-cluster');
        expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      });

      it("takes a physical backup of the database's file, and refuses a volume snapshot of it", async () => {
        objects['firebirddatabases/sales'] = sales();
        await controller.reconcileBackup(makeBackup({ spec: { clusterName: 'test-cluster', type: 'physical', database: 'sales' } }));
        const pod = batchApi.createNamespacedJob.mock.calls[0][0].body.spec.template.spec;
        // server-side (no S3): fbsvcmgr's nbackup on the primary, in the Job's container
        const env = pod.containers[0].env as Array<{ name: string; value?: string }>;
        expect(env.find((e) => e.name === 'DATABASE_PATH')?.value).toBe('/var/lib/firebird/data/sales-2026.fdb');
        // on the primary through its server: no segment server request about the database
        expect(env.find((e) => e.name === 'SEGMENT_DATABASE')).toBeUndefined();
        await expect(
          controller.reconcileBackup(makeBackup({ spec: { clusterName: 'test-cluster', type: 'volumeSnapshot', database: 'sales' } })),
        ).rejects.toThrow('a volume snapshot covers the whole volume');
      });
    });

    it('waits while the cluster is hibernated', async () => {
      cluster.spec.hibernated = true;
      await controller.reconcileBackup(makeBackup());
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Pending', error: 'cluster is hibernated' });
    });

    it('skips reconciliation in a terminal state', async () => {
      await controller.reconcileBackup(makeBackup({ status: { phase: 'Completed' } }));
      expect(customApi.getNamespacedCustomObject).not.toHaveBeenCalled();
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    });

    it('does not patch an unchanged status', async () => {
      batchApi.readNamespacedJob.mockResolvedValue({});
      await controller.reconcileBackup(
        makeBackup({
          status: {
            phase: 'Running',
            startTime: '2026-01-01T00:00:00.000Z',
            jobName: 'backup-test-backup',
            backupFileName: 'backup-test-backup.fbk',
            location: '/var/lib/firebird/data/backup-test-backup.fbk',
          },
        }),
      );
      expect(customApi.patchNamespacedCustomObjectStatus).not.toHaveBeenCalled();
    });

    it('marks an invalid spec Failed', async () => {
      await expect(
        controller.reconcileBackup(makeBackup({ spec: { clusterName: 'test-cluster', type: 'physical', verify: true } })),
      ).rejects.toThrow(ValidationError);
      expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringContaining('verify') });
    });

    it('takes physical backups to S3 on clusters with replication', async () => {
      cluster.spec.replication = { enabled: true };
      const s3 = { bucket: 'b', secretRef: { name: 's' } };
      await controller.reconcileBackup(makeBackup({ spec: { clusterName: 'test-cluster', type: 'physical', s3 } }));
      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.spec?.template.spec?.initContainers?.map((c) => c.name)[0]).toBe('agent-install');
      expect(job.spec?.template.spec?.initContainers?.[1].args?.[0]).toContain('fb-agent backup-file get');
      expect(lastStatus()).toMatchObject({ phase: 'Running', location: 's3://b/nbackup-l0-test-backup.nbk' });
    });

    it('retries API errors without failing the backup', async () => {
      customApi.getNamespacedCustomObject.mockRejectedValue(new Error('connection refused'));
      await expect(controller.reconcileBackup(makeBackup())).rejects.toThrow('connection refused');
      expect(customApi.patchNamespacedCustomObjectStatus).not.toHaveBeenCalled();
    });

    describe('status writes conditional on the copy read (CloudNativePG #11617)', () => {
      const versioned = (resourceVersion: string, status?: FirebirdBackup['status']) =>
        makeBackup({ metadata: { name: 'test-backup', namespace: 'default', resourceVersion }, ...(status ? { status } : {}) });
      // what the API server answers a JSON patch whose test operation fails
      const testFailed = Object.assign(new Error('the server rejected our request due to an error in our request'), { code: 422 });

      it("tests the copy's resourceVersion before replacing the status", async () => {
        await controller.reconcileBackup(versioned('41'));
        const body = customApi.patchNamespacedCustomObjectStatus.mock.calls[0][0].body;
        expect(body[0]).toEqual({ op: 'test', path: '/metadata/resourceVersion', value: '41' });
        expect(body[1]).toMatchObject({ op: 'replace', path: '/status', value: { phase: 'Running' } });
        // a copy without a version (never from the API server) is written as before
        customApi.patchNamespacedCustomObjectStatus.mockClear();
        await controller.reconcileBackup(makeBackup());
        expect(customApi.patchNamespacedCustomObjectStatus.mock.calls[0][0].body.map((op: { op: string }) => op.op)).toEqual(['replace']);
      });

      it('writes nothing, and records no event, from a copy older than the stored backup', async () => {
        const record = vi.spyOn(EventRecorder.prototype, 'record').mockResolvedValue(undefined);
        // the Job finished; this copy still says Running, from before the write that recorded Completed
        batchApi.readNamespacedJob.mockResolvedValue({ ...complete, metadata: { name: 'backup-test-backup' } });
        customApi.patchNamespacedCustomObjectStatus.mockRejectedValue(testFailed);
        await expect(controller.reconcileBackup(versioned('41', { phase: 'Running', startTime: '2026-01-01T00:00:00.000Z' }))).resolves.toBeUndefined();
        expect(customApi.patchNamespacedCustomObjectStatus).toHaveBeenCalledTimes(1);
        expect(record.mock.calls.map((c) => c[2])).not.toContain('BackupCompleted');
        record.mockRestore();
      });

      it('records the terminal event once the status is written', async () => {
        const record = vi.spyOn(EventRecorder.prototype, 'record').mockResolvedValue(undefined);
        batchApi.readNamespacedJob.mockResolvedValue({ ...complete, metadata: { name: 'backup-test-backup' } });
        const order: string[] = [];
        customApi.patchNamespacedCustomObjectStatus.mockImplementation(async () => {
          order.push('status');
          return { metadata: { resourceVersion: '42' } };
        });
        record.mockImplementation(async (_o, _t, reason) => {
          order.push(reason);
        });
        const copy = versioned('41', { phase: 'Running', startTime: '2026-01-01T00:00:00.000Z' });
        await controller.reconcileBackup(copy);
        expect(order).toEqual(['status', 'BackupCompleted']);
        // the copy follows its own write, so a later write of the same reconcile is not refused
        expect(copy.metadata.resourceVersion).toBe('42');
        record.mockRestore();
      });

      it('still fails on other API errors', async () => {
        customApi.patchNamespacedCustomObjectStatus.mockRejectedValue(Object.assign(new Error('forbidden'), { code: 403 }));
        await expect(controller.reconcileBackup(versioned('41'))).rejects.toThrow('forbidden');
        // a 422 without a test operation (a copy without a version) is not taken for a stale copy
        customApi.patchNamespacedCustomObjectStatus.mockRejectedValue(testFailed);
        await expect(controller.reconcileBackup(makeBackup())).rejects.toThrow('rejected');
      });

      it('applies to restores and schedules too', async () => {
        customApi.patchNamespacedCustomObjectStatus.mockRejectedValue(testFailed);
        const restore = makeRestore();
        restore.metadata.resourceVersion = '7';
        await expect(controller.reconcileRestore(restore)).resolves.toBeUndefined();
        expect(customApi.patchNamespacedCustomObjectStatus.mock.calls.at(-1)[0].body[0]).toEqual({ op: 'test', path: '/metadata/resourceVersion', value: '7' });
        const schedule: FirebirdScheduledBackup = {
          apiVersion: 'firebird.cloudnative-firebird.io/v1',
          kind: 'FirebirdScheduledBackup',
          metadata: { name: 'nightly', namespace: 'default', resourceVersion: '9' },
          spec: { clusterName: 'test-cluster', schedule: '0 2 * * *' },
        };
        await expect(controller.reconcileScheduledBackup(schedule)).resolves.toBeUndefined();
        expect(customApi.patchNamespacedCustomObjectStatus.mock.calls.at(-1)[0].body[0]).toEqual({ op: 'test', path: '/metadata/resourceVersion', value: '9' });
      });
    });
  });

  describe('FirebirdRestore', () => {
    it('restores a server-side backupPath into restore-<name>.fdb', async () => {
      await controller.reconcileRestore(makeRestore());
      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.metadata?.name).toBe('restore-test-restore');
      expect(job.spec?.template.spec?.containers[0].args?.[0]).toContain('action_restore');
      expect(lastStatus()).toMatchObject({
        phase: 'Restoring',
        targetPath: '/var/lib/firebird/data/restore-test-restore.fdb',
      });
    });

    it('waits for the referenced FirebirdBackup to complete, then restores it', async () => {
      const backup = makeBackup({ metadata: { name: 'nightly', namespace: 'default' }, status: { phase: 'Running' } });
      objects['firebirdbackups/nightly'] = backup;
      await controller.reconcileRestore(makeRestore({ backupPath: undefined, backupName: 'nightly' }));
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Pending', error: expect.stringContaining('nightly') });

      backup.status = { phase: 'Completed', backupFileName: 'backup-nightly.fbk' };
      await controller.reconcileRestore(makeRestore({ backupPath: undefined, backupName: 'nightly' }));
      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.spec?.template.spec?.containers[0].args?.[0]).toContain('/var/lib/firebird/data/backup-nightly.fbk');
    });

    it('fails when the referenced backup failed or does not exist', async () => {
      objects['firebirdbackups/broken'] = makeBackup({ status: { phase: 'Failed' } });
      await expect(controller.reconcileRestore(makeRestore({ backupPath: undefined, backupName: 'broken' }))).rejects.toThrow(
        ValidationError,
      );
      await expect(controller.reconcileRestore(makeRestore({ backupPath: undefined, backupName: 'missing' }))).rejects.toThrow(
        'not found',
      );
      expect(lastStatus()).toMatchObject({ phase: 'Failed' });
    });

    it('refuses a target that already exists on the primary, without creating the Job', async () => {
      segment.mockResolvedValue(['OK yes']);
      await expect(controller.reconcileRestore(makeRestore({ targetDatabase: 'old.fdb' }))).rejects.toThrow(
        'targetDatabase old.fdb already exists on test-cluster-1',
      );
      // asked from the primary (Lease holder), signed with the SYSDBA password
      expect(segment).toHaveBeenCalledWith('test-cluster-1.test-cluster-headless.default.svc', 3051, 'masterkey EXISTS old.fdb', undefined);
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringContaining('never overwrite') });
    });

    it('creates the Job when the segment server cannot tell (no answer, earlier version, no password)', async () => {
      segment.mockRejectedValueOnce(new Error('timed out'));
      await controller.reconcileRestore(makeRestore());
      segment.mockResolvedValueOnce(['ERR bad request']);
      await controller.reconcileRestore(makeRestore({ targetDatabase: 'b.fdb' }));
      // a superuser Secret that cannot be read: nothing to sign with, so nothing is asked
      cluster.spec.superuserSecret = { name: 'missing' };
      segment.mockClear();
      await controller.reconcileRestore(makeRestore({ targetDatabase: 'c.fdb' }));
      expect(segment).not.toHaveBeenCalled();
      expect(batchApi.createNamespacedJob).toHaveBeenCalledTimes(3);
    });

    it('refuses to restore over the cluster database', async () => {
      await expect(controller.reconcileRestore(makeRestore({ targetDatabase: 'mydb.fdb' }))).rejects.toThrow('cluster database');
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Failed' });
    });

    it('restores a physical backup from S3, with or without replication', async () => {
      const s3 = { bucket: 'b', secretRef: { name: 's' } };
      objects['firebirdbackups/base'] = makeBackup({
        metadata: { name: 'base', namespace: 'default' },
        spec: { clusterName: 'test-cluster', type: 'physical', s3 },
        status: { phase: 'Completed', backupFileName: 'nbackup-l0-base.nbk' },
      });
      const restore = makeRestore({ backupPath: undefined, backupName: 'base' });
      // without replication the files go through the instance's backup file server
      await controller.reconcileRestore(restore);
      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.spec?.template.spec?.initContainers?.map((c) => c.name)[0]).toBe('agent-install');
      expect(job.spec?.template.spec?.initContainers?.[1].args?.[0]).toContain(`/opt/fb-agent/fb-agent objects get 'nbackup-l0-base.nbk'`);
      expect(job.spec?.template.spec?.containers[0].args?.[0]).toContain('action_nrest');
    });

    it('replays the journal archive for pointInTime, and fails without one or with a logical backup', async () => {
      objects['firebirdbackups/logical'] = makeBackup({
        metadata: { name: 'logical', namespace: 'default' },
        status: { phase: 'Completed', backupFileName: 'backup-logical.fbk' },
      });
      await expect(
        controller.reconcileRestore(makeRestore({ backupPath: undefined, backupName: 'logical', pointInTime: {} })),
      ).rejects.toThrow('physical');
      const physical = makeRestore({ backupPath: 'l0.nbk', restoreType: 'physical', pointInTime: {} });
      await expect(controller.reconcileRestore(physical)).rejects.toThrow('journal archive');
      expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
      expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringContaining('journalArchiveS3') });

      cluster.spec.replication = { enabled: true, journalArchiveS3: { bucket: 'j' } };
      await controller.reconcileRestore(physical);
      const job = batchApi.createNamespacedJob.mock.calls[0][0].body as V1Job;
      expect(job.spec?.template.spec?.containers.map((c) => c.name)).toEqual(['firebird-restore', 'journal-fetch']);
      expect(lastStatus()).toMatchObject({ phase: 'Restoring' });
    });

    it('follows the Job to Completed', async () => {
      batchApi.readNamespacedJob.mockResolvedValue(complete);
      await controller.reconcileRestore(makeRestore({}, { phase: 'Restoring' }));
      expect(lastStatus()).toMatchObject({ phase: 'Completed' });
    });
  });

  describe('FirebirdScheduledBackup', () => {
    const scheduled: FirebirdScheduledBackup = {
      apiVersion: 'firebird.cloudnative-firebird.io/v1',
      kind: 'FirebirdScheduledBackup',
      metadata: { name: 'nightly-backup', namespace: 'default' },
      spec: { clusterName: 'test-cluster', schedule: '0 2 * * *' },
    };

    it('creates the CronJob and records its name', async () => {
      await controller.reconcileScheduledBackup(scheduled);
      expect(batchApi.createNamespacedCronJob.mock.calls[0][0].body.metadata.name).toBe('sched-backup-nightly-backup');
      expect(lastStatus()).toEqual({
        cronJobName: 'sched-backup-nightly-backup',
        lastCheckTime: expect.any(String),
        nextScheduleTime: expect.stringMatching(/T02:00:00\.000Z$/),
        suspended: false,
      });
      expect(new Date(lastStatus().nextScheduleTime).getTime()).toBeGreaterThan(new Date(lastStatus().lastCheckTime).getTime());
    });

    it('records the check without a next time while suspended', async () => {
      await controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, suspend: true } });
      expect(lastStatus()).toEqual({ cronJobName: 'sched-backup-nightly-backup', lastCheckTime: expect.any(String), suspended: true });
      // a suspended schedule loses the next time it had
      await controller.reconcileScheduledBackup({
        ...scheduled,
        spec: { ...scheduled.spec, suspend: true },
        status: { cronJobName: 'sched-backup-nightly-backup', nextScheduleTime: '2026-01-03T02:00:00.000Z' },
      });
      expect(lastStatus()).toEqual({ cronJobName: 'sched-backup-nightly-backup', lastCheckTime: expect.any(String), suspended: true });
    });

    it('records an event when the schedule is suspended or resumed, not on its first check', async () => {
      const record = vi.spyOn(EventRecorder.prototype, 'record').mockResolvedValue(undefined);
      const reasons = () => record.mock.calls.map((c) => c[2]);
      // the first check: the state is recorded, no event
      await controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, suspend: true } });
      expect(lastStatus().suspended).toBe(true);
      expect(reasons()).toEqual([]);
      // unchanged: nothing
      await controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, suspend: true }, status: { suspended: true } });
      expect(reasons()).toEqual([]);
      // resumed, with the next time
      await controller.reconcileScheduledBackup({ ...scheduled, status: { suspended: true } });
      expect(record).toHaveBeenLastCalledWith(
        expect.objectContaining({ kind: 'FirebirdScheduledBackup', metadata: scheduled.metadata }),
        'Normal',
        'ScheduleResumed',
        expect.stringMatching(/^schedule 0 2 \* \* \* resumed: next backup at \d{4}-\d\d-\d\dT02:00:00\.000Z$/),
      );
      expect(lastStatus().suspended).toBe(false);
      // suspended again
      await controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, suspend: true }, status: { suspended: false } });
      expect(record).toHaveBeenLastCalledWith(expect.anything(), 'Normal', 'ScheduleSuspended', 'schedule 0 2 * * * suspended: no backups until it is resumed');
      expect(reasons()).toEqual(['ScheduleResumed', 'ScheduleSuspended']);
      record.mockRestore();
    });

    it("backs up a FirebirdDatabase's file on schedule", async () => {
      objects['firebirddatabases/sales'] = {
        metadata: { name: 'sales' },
        spec: { clusterName: 'test-cluster' },
        status: { phase: 'Creating' },
      };
      await controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, database: 'sales' } });
      const env = batchApi.createNamespacedCronJob.mock.calls[0][0].body.spec.jobTemplate.spec.template.spec.containers[0].env;
      expect(env.find((e: { name: string }) => e.name === 'DATABASE_PATH').value).toBe('/var/lib/firebird/data/sales.fdb');
      await expect(
        controller.reconcileScheduledBackup({ ...scheduled, spec: { ...scheduled.spec, database: 'missing' } }),
      ).rejects.toThrow('FirebirdDatabase missing not found');
    });

    it('updates a changed CronJob and reports its schedule times', async () => {
      batchApi.readNamespacedCronJob.mockResolvedValue({ spec: { schedule: '0 1 * * *' }, metadata: {} });
      batchApi.patchNamespacedCronJob.mockResolvedValue({
        status: { lastScheduleTime: new Date('2026-01-02T02:00:00Z'), lastSuccessfulTime: new Date('2026-01-02T02:01:00Z') },
      });
      await controller.reconcileScheduledBackup(scheduled);
      expect(batchApi.patchNamespacedCronJob).toHaveBeenCalled();
      expect(lastStatus()).toEqual({
        cronJobName: 'sched-backup-nightly-backup',
        lastScheduleTime: '2026-01-02T02:00:00.000Z',
        lastSuccessfulTime: '2026-01-02T02:01:00.000Z',
        lastCheckTime: expect.any(String),
        nextScheduleTime: expect.stringMatching(/T02:00:00\.000Z$/),
        suspended: false,
      });
    });
  });
});
