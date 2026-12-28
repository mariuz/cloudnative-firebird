import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { BatchV1Api, CoordinationV1Api, CoreV1Api, CustomObjectsApi, KubeConfig, V1Secret } from '@kubernetes/client-node';
import {
  OBJECT_STORE_OVERRIDE_LABEL,
  objectStoreOverrideFindings,
  objectStoreOverrideMessage,
  objectStoreOverridePolicy,
  storeEndpoint,
  storesIn,
} from '../src/utils/object-store-overrides';
import { AdmissionLookups, createAdmissionValidator } from '../src/utils/admission';
import { AdmissionRequest } from '../src/utils/webhook';
import { FirebirdBackupController } from '../src/controllers/backup.controller';
import { EventRecorder } from '../src/utils/events';
import { FirebirdBackup, FirebirdCluster, FirebirdRestore, FirebirdScheduledBackup } from '../src/types';

const minio = { endpoint: 'http://minio:9000', bucket: 'backups', prefix: 'db/', secretRef: { name: 'minio-creds' } };

const makeCluster = (spec: Partial<FirebirdCluster['spec']> = {}): FirebirdCluster => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdCluster',
  metadata: { name: 'db', namespace: 'default' },
  spec: { instances: 1, storage: { size: '1Gi' }, ...spec },
});

// the cluster's own stores: backups on MinIO, the journal archive on Azure
const cluster = makeCluster({
  backup: { enabled: true, s3: minio },
  replication: { enabled: true, journalArchiveAzureBlob: { storageAccount: 'acct', container: 'journal', secretRef: { name: 'azure-sas' } } },
} as Partial<FirebirdCluster['spec']>);

const labelled = (name: string): V1Secret => ({ metadata: { name, labels: { [OBJECT_STORE_OVERRIDE_LABEL]: 'allowed' } } });
const secrets: Record<string, V1Secret> = {
  'minio-creds': { metadata: { name: 'minio-creds' } },
  'other-creds': { metadata: { name: 'other-creds' } },
  'ok-creds': labelled('ok-creds'),
  'sse-key': { metadata: { name: 'sse-key' } },
};
const secret = async (name: string) => secrets[name];

describe('the stores a resource names itself', () => {
  it('are found anywhere in a spec, of every kind', () => {
    const found = storesIn(cluster.spec).map((s) => `${s.path} ${s.store.store ?? 's3'} ${s.store.bucket}`);
    expect(found).toEqual(['spec.backup.s3 s3 backups', 'spec.replication.journalArchiveAzureBlob azure journal']);
    const restore = { s3: minio, pointInTime: { journalGCS: { bucket: 'j' } } };
    expect(storesIn(restore, 'spec').map((s) => s.path)).toEqual(['spec.s3', 'spec.pointInTime.journalGCS']);
  });

  it('go to their endpoint, or the service\'s own', () => {
    expect(storeEndpoint({ bucket: 'b', endpoint: 'HTTP://MinIO:9000/' })).toBe('http://minio:9000');
    expect(storeEndpoint({ bucket: 'b' })).toBe('aws');
    expect(storeEndpoint({ store: 'azure', storageAccount: 'Acct', bucket: 'c' })).toBe('https://acct.blob.core.windows.net');
    expect(storeEndpoint({ store: 'gcs', bucket: 'b' })).toBe('https://storage.googleapis.com');
  });

  it('are allowed on the cluster\'s endpoints with its Secrets, whatever the bucket and prefix', async () => {
    expect(await objectStoreOverrideFindings({ s3: { ...minio, bucket: 'elsewhere', prefix: 'x/' } }, cluster, secret)).toEqual([]);
    // the same endpoint without a Secret: the pods' own credentials, on the cluster's endpoint
    expect(await objectStoreOverrideFindings({ s3: { endpoint: 'http://minio:9000', bucket: 'b' } }, cluster, secret)).toEqual([]);
    expect(await objectStoreOverrideFindings({ azureBlob: { storageAccount: 'acct', container: 'other', secretRef: { name: 'azure-sas' } } }, cluster, secret)).toEqual([]);
    // no store of its own
    expect(await objectStoreOverrideFindings({ clusterName: 'db' }, cluster, secret)).toEqual([]);
  });

  it('need the opt-in label on their Secrets off the cluster\'s stores', async () => {
    // another endpoint with the cluster's Secret: its credentials would go there
    expect(await objectStoreOverrideFindings({ s3: { ...minio, endpoint: 'https://evil.example' } }, cluster, secret)).toEqual([
      "spec.s3: endpoint https://evil.example is not one of cluster db's stores, and Secret minio-creds is not labelled " +
        `${OBJECT_STORE_OVERRIDE_LABEL}=allowed`,
    ]);
    // the cluster's endpoint with a Secret of its own, and an SSE-C key
    expect(await objectStoreOverrideFindings({ s3: { ...minio, secretRef: { name: 'other-creds' }, sseCustomerKey: { name: 'sse-key' } } }, cluster, secret)).toEqual([
      `spec.s3: Secrets other-creds, sse-key not named by cluster db's stores are not labelled ${OBJECT_STORE_OVERRIDE_LABEL}=allowed`,
    ]);
    // a missing Secret is not labelled either
    expect(await objectStoreOverrideFindings({ s3: { ...minio, secretRef: { name: 'missing' } } }, cluster, secret)).toHaveLength(1);
    // labelled: allowed, on any endpoint
    expect(await objectStoreOverrideFindings({ s3: { ...minio, endpoint: 'https://elsewhere.example', secretRef: { name: 'ok-creds' } } }, cluster, secret)).toEqual([]);
    // another storage account is another endpoint, where the SAS token would go
    const [azure] = await objectStoreOverrideFindings({ azureBlob: { storageAccount: 'theirs', container: 'c', secretRef: { name: 'azure-sas' } } }, cluster, secret);
    expect(azure).toMatch(/^spec.azureBlob: endpoint https:\/\/theirs.blob.core.windows.net is not one of cluster db's stores, and Secret azure-sas/);
  });

  it('off the cluster\'s endpoints without a Secret have no opt-in: the pods\' own credentials would go there', async () => {
    const [gcs] = await objectStoreOverrideFindings({ pointInTime: { journalGCS: { bucket: 'j' } } }, cluster, secret);
    expect(gcs).toMatch(/^spec.pointInTime.journalGCS: endpoint https:\/\/storage.googleapis.com is not one of cluster db's stores, and the override names no Secret/);
  });

  it('are warned about by default, refused with OBJECT_STORE_OVERRIDES=refuse', () => {
    expect(objectStoreOverridePolicy({})).toBe('warn');
    expect(objectStoreOverridePolicy({ OBJECT_STORE_OVERRIDES: 'warn' })).toBe('warn');
    expect(objectStoreOverridePolicy({ OBJECT_STORE_OVERRIDES: ' Refuse ' })).toBe('refuse');
    expect(objectStoreOverrideMessage(['a', 'b'], 'warn')).toMatch(/^a; b: allowed for now: a later release refuses it/);
    expect(objectStoreOverrideMessage(['a'], 'refuse')).toMatch(/^a: refused \(OBJECT_STORE_OVERRIDES=refuse/);
  });
});

describe('the admission webhook', () => {
  const lookups: AdmissionLookups = {
    cluster: async (_ns, name) => (name === 'db' ? cluster : undefined),
    backup: async () => undefined,
    secret: async (_ns, name) => secrets[name],
  };
  const req = (kind: string, spec: object): AdmissionRequest => ({
    uid: 'u',
    kind: { group: 'firebird.cloudnative-firebird.io', version: 'v1', kind },
    operation: 'CREATE',
    namespace: 'default',
    object: { metadata: { name: 'x', namespace: 'default' }, spec },
  });
  const evil = { ...minio, endpoint: 'https://evil.example' };
  afterEach(() => vi.unstubAllEnvs());

  it('warns about a backup, a schedule or a restore off the cluster\'s stores', async () => {
    const validate = createAdmissionValidator(lookups);
    for (const [kind, spec] of [
      ['FirebirdBackup', { clusterName: 'db', s3: evil }],
      ['FirebirdScheduledBackup', { clusterName: 'db', schedule: '0 2 * * *', s3: evil }],
      ['FirebirdRestore', { clusterName: 'db', backupPath: 'x.fbk', s3: evil }],
    ] as const) {
      const out = await validate(req(kind, spec));
      expect(out.denied, kind).toBeUndefined();
      expect(out.warnings?.find((w) => w.startsWith('spec.s3: endpoint https://evil.example')), kind).toMatch(/allowed for now: a later release refuses it/);
    }
    // on the cluster's store: no warning
    expect((await validate(req('FirebirdBackup', { clusterName: 'db', s3: minio }))).warnings ?? []).toEqual([]);
  });

  it('refuses them with OBJECT_STORE_OVERRIDES=refuse', async () => {
    vi.stubEnv('OBJECT_STORE_OVERRIDES', 'refuse');
    const validate = createAdmissionValidator(lookups);
    expect((await validate(req('FirebirdBackup', { clusterName: 'db', s3: evil }))).denied).toMatch(/^spec.s3: endpoint https:\/\/evil.example .*: refused/);
    expect((await validate(req('FirebirdRestore', { clusterName: 'db', backupPath: 'x.fbk', s3: evil }))).denied).toMatch(/refused/);
    expect((await validate(req('FirebirdBackup', { clusterName: 'db', s3: { ...evil, secretRef: { name: 'ok-creds' } } }))).denied).toBeUndefined();
    // a cluster not there (yet): left to the operator
    expect((await validate(req('FirebirdBackup', { clusterName: 'later', s3: evil }))).denied).toBeUndefined();
  });
});

describe('the operator', () => {
  const notFound = Object.assign(new Error('not found'), { code: 404 });
  let batchApi: Record<string, ReturnType<typeof vi.fn>>;
  let customApi: Record<string, ReturnType<typeof vi.fn>>;
  let controller: FirebirdBackupController;
  let record: ReturnType<typeof vi.spyOn>;
  const evil = { ...minio, endpoint: 'https://evil.example' };

  beforeEach(() => {
    batchApi = {
      readNamespacedJob: vi.fn().mockRejectedValue(notFound),
      createNamespacedJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
      readNamespacedCronJob: vi.fn().mockRejectedValue(notFound),
      createNamespacedCronJob: vi.fn().mockImplementation(({ body }) => Promise.resolve(body)),
      listNamespacedJob: vi.fn().mockResolvedValue({ items: [] }),
    };
    customApi = {
      getNamespacedCustomObject: vi.fn().mockImplementation(({ plural }) => (plural === 'firebirdclusters' ? Promise.resolve(cluster) : Promise.reject(notFound))),
      patchNamespacedCustomObjectStatus: vi.fn().mockResolvedValue({}),
    };
    const coreApi = {
      readNamespacedSecret: vi.fn().mockImplementation(({ name }) => (secrets[name] ? Promise.resolve(secrets[name]) : Promise.reject(notFound))),
    };
    const kubeConfig = new KubeConfig();
    vi.spyOn(kubeConfig, 'makeApiClient').mockImplementation((apiClass: unknown) => {
      if (apiClass === BatchV1Api) return batchApi as unknown as BatchV1Api;
      if (apiClass === CustomObjectsApi) return customApi as unknown as CustomObjectsApi;
      if (apiClass === CoreV1Api) return coreApi as unknown as CoreV1Api;
      if (apiClass === CoordinationV1Api) return { readNamespacedLease: vi.fn().mockResolvedValue({ spec: { holderIdentity: 'db-0' } }) } as never;
      return {} as never;
    });
    record = vi.spyOn(EventRecorder.prototype, 'record').mockResolvedValue(undefined);
    controller = new FirebirdBackupController(kubeConfig, vi.fn().mockResolvedValue(['OK no']));
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  const lastStatus = () => customApi.patchNamespacedCustomObjectStatus.mock.calls.at(-1)?.[0].body.at(-1).value;
  const reasons = () => record.mock.calls.map((c) => c[2]);
  const backup = (s3: object): FirebirdBackup => ({
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdBackup',
    metadata: { name: 'b', namespace: 'default' },
    spec: { clusterName: 'db', type: 'logical', s3 } as FirebirdBackup['spec'],
  });
  const restore = (s3: object): FirebirdRestore => ({
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdRestore',
    metadata: { name: 'r', namespace: 'default' },
    spec: { clusterName: 'db', backupPath: 'x.fbk', s3 } as FirebirdRestore['spec'],
  });
  const schedule = (s3: object, status?: FirebirdScheduledBackup['status']): FirebirdScheduledBackup => ({
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdScheduledBackup',
    metadata: { name: 'nightly', namespace: 'default' },
    spec: { clusterName: 'db', schedule: '0 2 * * *', s3, restoreDrill: { schedule: '* * * * *' } } as FirebirdScheduledBackup['spec'],
    ...(status ? { status } : {}),
  });

  it('runs a backup or a restore off the cluster\'s stores with a warning event, by default', async () => {
    await controller.reconcileBackup(backup(evil));
    expect(batchApi.createNamespacedJob).toHaveBeenCalledTimes(1);
    expect(record.mock.calls[0].slice(1, 3)).toEqual(['Warning', 'ObjectStoreOverride']);
    expect(record.mock.calls[0][3]).toMatch(/^spec.s3: endpoint https:\/\/evil.example .*allowed for now/);
    await controller.reconcileRestore(restore(evil));
    expect(batchApi.createNamespacedJob).toHaveBeenCalledTimes(2);
    expect(reasons().filter((r) => r === 'ObjectStoreOverride')).toHaveLength(2);
  });

  it('runs one on the cluster\'s stores without a word', async () => {
    await controller.reconcileBackup(backup(minio));
    expect(batchApi.createNamespacedJob).toHaveBeenCalledTimes(1);
    expect(reasons()).not.toContain('ObjectStoreOverride');
  });

  it('fails them with OBJECT_STORE_OVERRIDES=refuse', async () => {
    vi.stubEnv('OBJECT_STORE_OVERRIDES', 'refuse');
    // the operator fails them for good (and reports the ValidationError, as for any invalid spec)
    await expect(controller.reconcileBackup(backup(evil))).rejects.toThrow(/refused/);
    expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringMatching(/^spec.s3: endpoint https:\/\/evil.example .*: refused/) });
    await expect(controller.reconcileRestore(restore(evil))).rejects.toThrow(/refused/);
    expect(batchApi.createNamespacedJob).not.toHaveBeenCalled();
    expect(lastStatus()).toMatchObject({ phase: 'Failed', error: expect.stringMatching(/refused/) });
  });

  it('records a schedule\'s override in its status, with an event as it changes', async () => {
    await controller.reconcileScheduledBackup(schedule(evil));
    const status = lastStatus();
    expect(status.objectStoreOverride).toMatch(/^spec.s3: endpoint https:\/\/evil.example .*allowed for now/);
    expect(reasons()).toContain('ObjectStoreOverride');
    expect(batchApi.createNamespacedCronJob.mock.calls[0][0].body.spec.suspend).toBe(false);
    // the same again: no second event
    record.mockClear();
    await controller.reconcileScheduledBackup(schedule(evil, status));
    expect(reasons()).not.toContain('ObjectStoreOverride');
    // allowed again: the field goes
    await controller.reconcileScheduledBackup(schedule(minio, status));
    expect(lastStatus().objectStoreOverride).toBeUndefined();
  });

  it('suspends a schedule and its drills with OBJECT_STORE_OVERRIDES=refuse', async () => {
    vi.stubEnv('OBJECT_STORE_OVERRIDES', 'refuse');
    await controller.reconcileScheduledBackup(schedule(evil));
    expect(batchApi.createNamespacedCronJob.mock.calls[0][0].body.spec.suspend).toBe(true);
    expect(record.mock.calls.find((c) => c[2] === 'ObjectStoreOverride')?.[3]).toMatch(/refused .*: the schedule is suspended until it is allowed$/);
    expect(reasons()).not.toContain('RestoreDrillStarted');
    // spec.suspend stays the user's: no ScheduleSuspended / ScheduleResumed
    expect(lastStatus().suspended).toBe(false);
  });
});
