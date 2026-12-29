import { describe, it, expect, vi, beforeEach } from 'vitest';
import { readFileSync, mkdtempSync, writeFileSync, mkdirSync } from 'fs';
import { spawnSync } from 'child_process';
import { tmpdir } from 'os';
import { join } from 'path';
import { V1Pod } from '@kubernetes/client-node';
import { PluginApi, PluginIo, run } from '../src/plugin/cli';
import {
  buildUpgradeCheckJob,
  changeKind,
  checkOutcome,
  conversionRate,
  DEFAULT_RATE_MIB,
  formatBytes,
  formatDuration,
  IMAGE_CHECK_SCRIPT,
  parseImageFacts,
  parseVolumeFacts,
  SECURITY_DB,
  UPGRADE_CHECK_CONTAINERS,
  UPGRADE_CHECK_UID,
  UPGRADE_WORK_DIR,
  upgradePlan,
  UpgradePlanInput,
  VOLUME_SCRIPT,
} from '../src/plugin/upgrade';
import { FIREBIRD_DATA_DIR, FIREBIRD_UID, SECURITY_DB_PATH } from '../src/utils/resources';
import { IMAGE_CHECK_CONTAINERS, imageChangeKind, parseImageCheck } from '../src/utils/major-upgrade';
import { FirebirdCluster, FirebirdDatabase, FirebirdScheduledBackup } from '../src/types';

const GiB = 1024 ** 3;
const MiB = 1024 ** 2;
const DB = '/var/lib/firebird/data/mydb.fdb';

const makeCluster = (spec: Partial<FirebirdCluster['spec']> = {}, status: FirebirdCluster['status'] = {}): FirebirdCluster => ({
  apiVersion: 'firebird.cloudnative-firebird.io/v1',
  kind: 'FirebirdCluster',
  metadata: { name: 'db', namespace: 'prod' },
  spec: { instances: 2, storage: { size: '10Gi' }, replication: { enabled: true }, imageName: 'firebirdsql/firebird:5', ...spec },
  status,
});

const fb5 = { ods: '13.1', version: '5.0.4.1812' };
const fb6 = { ods: '14.0', version: '6.0.0.2455' };

const checkPod = (from?: string, to?: string, waiting?: string): V1Pod => ({
  metadata: { name: 'db-upgrade-check-x' },
  status: {
    phase: from && to ? 'Succeeded' : waiting ? 'Pending' : 'Failed',
    containerStatuses: [
      { name: 'current', image: 'a', imageID: '', ready: false, restartCount: 0, state: from ? { terminated: { exitCode: 0, message: from } } : { terminated: { exitCode: 1, reason: 'Error' } } },
      { name: 'new', image: 'b', imageID: '', ready: false, restartCount: 0, state: waiting ? { waiting: { reason: waiting, message: 'pull access denied' } } : to ? { terminated: { exitCode: 0, message: to } } : { terminated: { exitCode: 1, reason: 'Error' } } },
    ],
  },
});

describe('kubectl firebird upgrade: the pieces', () => {
  it('runs the operator image check script, with the operator paths and user', () => {
    expect(IMAGE_CHECK_SCRIPT).toBe(readFileSync(join(__dirname, '..', 'src', 'replication', 'image-check.sh'), 'utf8'));
    expect(SECURITY_DB).toBe(SECURITY_DB_PATH);
    expect(UPGRADE_WORK_DIR).toBe(`${FIREBIRD_DATA_DIR}/.major-upgrade`);
    expect(UPGRADE_CHECK_UID).toBe(FIREBIRD_UID);
    expect(UPGRADE_CHECK_CONTAINERS).toEqual(IMAGE_CHECK_CONTAINERS);
    for (const [message, from, to] of [['ODS 13.1 VERSION 5.0.4.1812', fb5, fb6], ['ODS 14.0 VERSION 6.0.0.1', fb6, fb5], ['ODS 13.0 VERSION 4.0.7', fb5, fb5]] as const) {
      expect(parseImageFacts(message)).toEqual(parseImageCheck(message));
      expect(changeKind(from, to)).toBe(imageChangeKind(from, to));
    }
    expect(parseImageFacts('garbage')).toBeUndefined();
  });

  it('builds a check Job with both images, the cluster scheduling and the operator user', () => {
    const cluster = makeCluster({ nodeSelector: { disk: 'ssd' }, imagePullPolicy: 'Always' } as Partial<FirebirdCluster['spec']>);
    const job = buildUpgradeCheckJob(cluster, 'firebirdsql/firebird:5', 'firebirdsql/firebird:6');
    expect(job.metadata?.name).toMatch(/^db-upgrade-check-[0-9a-f]{8}$/);
    expect(job.metadata?.labels?.['app.kubernetes.io/managed-by']).toBe('kubectl-firebird');
    const spec = job.spec!.template.spec!;
    expect(spec.containers.map((c) => [c.name, c.image])).toEqual([['current', 'firebirdsql/firebird:5'], ['new', 'firebirdsql/firebird:6']]);
    expect(spec.containers[0].command).toEqual(['/bin/sh', '-c', IMAGE_CHECK_SCRIPT]);
    expect(spec.securityContext?.runAsUser).toBe(FIREBIRD_UID);
    expect(spec.nodeSelector).toEqual({ disk: 'ssd' });
    expect(buildUpgradeCheckJob(cluster, 'firebirdsql/firebird:5', 'firebirdsql/firebird:6').metadata?.name).toBe(job.metadata?.name);
    expect(buildUpgradeCheckJob(cluster, 'firebirdsql/firebird:5', 'firebirdsql/firebird:7').metadata?.name).not.toBe(job.metadata?.name);
  });

  it('reads the check from the Job pod: the facts, a failure, an image that cannot be pulled, or still running', () => {
    expect(checkOutcome([checkPod('ODS 13.1 VERSION 5.0.4', 'ODS 14.0 VERSION 6.0.0')], 'a', 'b')).toEqual({ from: { ods: '13.1', version: '5.0.4' }, to: { ods: '14.0', version: '6.0.0' } });
    expect(checkOutcome([checkPod('ODS 13.1 VERSION 5.0.4', undefined)], 'a', 'b')).toEqual({ error: 'b: exit code 1 (Error)' });
    expect(checkOutcome([checkPod('ODS 13.1 VERSION 5.0.4', undefined, 'ImagePullBackOff')], 'a', 'b')).toEqual({ error: 'b: ImagePullBackOff (pull access denied)' });
    expect(checkOutcome([{ metadata: { name: 'p' }, status: { phase: 'Running', containerStatuses: [] } }], 'a', 'b')).toBeUndefined();
    expect(checkOutcome([], 'a', 'b')).toBeUndefined();
  });

  it('measures a volume with its script, and parses what it prints', () => {
    const dir = mkdtempSync(join(tmpdir(), 'upgrade-'));
    writeFileSync(join(dir, 'mydb.fdb'), Buffer.alloc(12345));
    mkdirSync(join(dir, 'work'));
    writeFileSync(join(dir, 'work', 'old.fdb'), Buffer.alloc(8192));
    const res = spawnSync('sh', ['-c', VOLUME_SCRIPT, 'sh', dir, join(dir, 'work'), join(dir, 'mydb.fdb'), join(dir, 'missing.fdb')], { encoding: 'utf8' });
    expect(res.status).toBe(0);
    const facts = parseVolumeFacts('db-0', res.stdout);
    expect(facts.error).toBeUndefined();
    expect(facts.free).toBeGreaterThan(0);
    expect(facts.size).toBeGreaterThanOrEqual(facts.free!);
    expect(facts.files).toEqual({ [join(dir, 'mydb.fdb')]: 12345 });
    expect(facts.leftover).toBeGreaterThanOrEqual(8192);
    expect(parseVolumeFacts('db-0', 'oops').error).toBe('no free space reported');
  });

  it('takes the conversion speed from --rate, else the newest restore drill, else the default', () => {
    const schedule = (name: string, time: string, restoredBytes: number, durationSeconds: number, outcome: 'Succeeded' | 'Failed' = 'Succeeded') =>
      ({
        metadata: { name },
        spec: { clusterName: 'db', schedule: '0 1 * * *' },
        status: { restoreDrill: { lastResult: { jobName: 'j', time, outcome, restoredBytes, durationSeconds } } },
      }) as unknown as FirebirdScheduledBackup;
    expect(conversionRate([], 'db', 50)).toEqual({ bytesPerSecond: 50 * MiB, source: '--rate 50 MiB/s' });
    expect(conversionRate([], 'db').bytesPerSecond).toBe(DEFAULT_RATE_MIB * MiB);
    const rate = conversionRate(
      [schedule('old', '2026-12-01T00:00:00Z', 100 * MiB, 1), schedule('new', '2026-12-20T00:00:00Z', 100 * MiB, 10), schedule('failed', '2026-12-25T00:00:00Z', MiB, 1, 'Failed')],
      'db',
    );
    expect(rate).toEqual({ bytesPerSecond: 10 * MiB, source: 'the restore drill of new (10.0 MiB/s)' });
    // a physical drill copies pages: it says nothing about a gbak restore
    const physical = schedule('chain', '2026-12-24T00:00:00Z', 1000 * MiB, 1);
    physical.spec.type = 'physical';
    expect(conversionRate([physical, schedule('new', '2026-12-20T00:00:00Z', 100 * MiB, 10)], 'db').bytesPerSecond).toBe(10 * MiB);
  });

  it('formats sizes and durations', () => {
    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(1.5 * GiB)).toBe('1.5 GiB');
    expect(formatDuration(42)).toBe('42s');
    expect(formatDuration(125)).toBe('2m 5s');
    expect(formatDuration(7260)).toBe('2h 1m');
  });
});

describe('kubectl firebird upgrade: the plan', () => {
  const base = (over: Partial<UpgradePlanInput> = {}): UpgradePlanInput => ({
    cluster: makeCluster(),
    from: 'firebirdsql/firebird:5',
    to: 'firebirdsql/firebird:6',
    change: 'spec.imageName: firebirdsql/firebird:5 -> firebirdsql/firebird:6',
    check: { from: fb5, to: fb6 },
    primary: 'db-1',
    volumes: [
      { pod: 'db-0', free: 5 * GiB, size: 10 * GiB, files: { [DB]: GiB, [SECURITY_DB]: 2 * MiB } },
      { pod: 'db-1', free: 5 * GiB, size: 10 * GiB, files: { [DB]: GiB, [SECURITY_DB]: 2 * MiB } },
    ],
    databases: [],
    rate: { bytesPerSecond: 20 * MiB, source: '20 MiB/s assumed' },
    ...over,
  });

  it('converts the primary database and every security database, discards the replicas and says how long it is offline', () => {
    const plan = upgradePlan(base());
    expect(plan.kind).toBe('Upgrade');
    expect(plan.blockers).toEqual([]);
    expect(plan.warnings).toEqual([]);
    const text = plan.lines.join('\n');
    expect(text).toContain('From:        firebirdsql/firebird:5 (Firebird 5.0.4.1812, ODS 13.1)');
    expect(text).toMatch(/db-0\s+replica\s+security 2\.0 MiB\s+4\.0 MiB\s+5\.0 GiB\s+ok/);
    expect(text).toMatch(/db-1\s+primary\s+database 1\.0 GiB, security 2\.0 MiB\s+2\.0 GiB\s+5\.0 GiB\s+ok/);
    // 2 x 1026 MiB at 20 MiB/s, and two minutes to stop and start
    expect(text).toContain('Offline:     about 3m 43s');
    expect(text).toContain("db-1's database is converted; db-0 discards its copies and is seeded again from it (1.0 GiB each)");
    expect(text).toContain('take a new base backup');
  });

  it('converts every database without replication', () => {
    const plan = upgradePlan(base({ cluster: makeCluster({ replication: undefined }), primary: undefined }));
    const text = plan.lines.join('\n');
    expect(text).toMatch(/db-0\s+standalone\s+database 1\.0 GiB/);
    expect(text).toMatch(/db-1\s+standalone\s+database 1\.0 GiB/);
    expect(text).not.toContain('Replication:');
  });

  it('converts the declarative databases and other data files, which a replica discards only when they are replicated', () => {
    const orders = '/var/lib/firebird/data/orders.fdb';
    const restored = '/var/lib/firebird/data/restore-nightly.fdb';
    const plan = upgradePlan(
      base({
        cluster: makeCluster({}, { replicatedDatabases: ['audit.fdb'] }),
        volumes: [
          { pod: 'db-0', free: 5 * GiB, files: { [DB]: GiB, [SECURITY_DB]: MiB, [orders]: 300 * MiB, [restored]: 100 * MiB, '/var/lib/firebird/data/tiny.fdb': 10 } },
          { pod: 'db-1', free: 5 * GiB, files: { [DB]: GiB, [SECURITY_DB]: MiB, [orders]: 300 * MiB, '/var/lib/firebird/data/system/other.fdb': GiB } },
        ],
        databases: [{ metadata: { name: 'orders' }, spec: { clusterName: 'db' }, status: { path: orders } } as FirebirdDatabase],
      }),
    );
    expect(plan.blockers).toEqual([]);
    const text = plan.lines.join('\n');
    // the replica keeps (converts) only what is not replicated: the restored file and its security database
    expect(text).toMatch(/db-0\s+replica\s+restore-nightly\.fdb 100\.0 MiB, security 1\.0 MiB\s+202\.0 MiB\s+5\.0 GiB\s+ok/);
    expect(text).toMatch(/db-1\s+primary\s+database 1\.0 GiB, orders\.fdb 300\.0 MiB, security 1\.0 MiB\s+2\.6 GiB\s+5\.0 GiB\s+ok/);
    expect(text).toContain("db-1's database and the replicated audit.fdb, orders.fdb are converted; db-0 discards its copies and is seeded again from it (1.3 GiB each)");
  });

  it('blocks on a volume without the space and on an upgrade under way', () => {
    const plan = upgradePlan(
      base({
        cluster: makeCluster({ replication: undefined }, { majorUpgrade: { from: 'a', to: 'b', fromOds: '13.1', toOds: '14.0', phase: 'Failed' } }),
        primary: undefined,
        volumes: [
          { pod: 'db-0', free: 5 * GiB, files: { [DB]: GiB, [SECURITY_DB]: MiB, '/var/lib/firebird/data/orders.fdb': 300 * MiB }, leftover: GiB },
          { pod: 'db-1', free: 2 * GiB, files: { [DB]: GiB, [SECURITY_DB]: MiB, '/var/lib/firebird/data/orders.fdb': 300 * MiB } },
        ],
      }),
    );
    expect(plan.blockers).toEqual([
      'a major upgrade from a to b is Failed: let it finish (or abandon it) first',
      'db-1 has 2.0 GiB free, the conversion needs 2.6 GiB (a backup and a new file of 1.3 GiB): grow spec.storage.size first',
    ]);
    expect(plan.warnings).toEqual([`db-0 keeps 1.0 GiB in ${UPGRADE_WORK_DIR} from an earlier upgrade: delete what is verified to free it`]);
    expect(plan.lines.join('\n')).toMatch(/db-1\s+standalone\s+database 1\.0 GiB, orders\.fdb 300\.0 MiB, security 1\.0 MiB.*NOT ENOUGH/);
  });

  it('warns about what the operator waits for, and volumes it could not measure', () => {
    const plan = upgradePlan(
      base({
        cluster: makeCluster({}, { switchover: { from: 'db-1', target: 'db-0', phase: 'Promoting' } as never, fencedInstances: ['db-1'] }),
        volumes: [{ pod: 'db-0', files: {}, error: 'the instance is Pending' }, { pod: 'db-1', free: 5 * GiB, files: { [DB]: GiB } }],
        paused: 'Reconciliation suspended by spec.suspended',
      }),
    );
    expect(plan.blockers).toEqual([]);
    expect(plan.warnings).toEqual([
      'Reconciliation suspended by spec.suspended: the operator makes no change until it is resumed',
      'a switchover is in progress: the upgrade waits for it',
      'the primary db-1 is fenced: the upgrade waits until it is unfenced',
      'db-0 could not be measured (the instance is Pending): check its free space by hand',
    ]);
    expect(plan.lines.join('\n')).toMatch(/db-0\s+replica\s+security, other files\s+\?\s+\?\s+not measured: the instance is Pending/);
  });

  it('reports a compatible change, a refused one and a failed check without measuring', () => {
    const compatible = upgradePlan(base({ check: { from: fb5, to: { ods: '13.1', version: '5.0.5' } }, volumes: [] }));
    expect(compatible.kind).toBe('Compatible');
    expect(compatible.blockers).toEqual([]);
    expect(compatible.lines.join('\n')).toContain('same on-disk structure: a rolling update');
    const refused = upgradePlan(base({ check: { from: fb6, to: fb5 } }));
    expect(refused.kind).toBe('Refused');
    expect(refused.blockers[0]).toContain('cannot open the databases of firebirdsql/firebird:5');
    const failed = upgradePlan(base({ check: { error: 'b: ImagePullBackOff' } }));
    expect(failed.blockers).toEqual(['the image check failed (b: ImagePullBackOff): the operator would keep the instances on firebirdsql/firebird:5']);
  });
});

describe('kubectl firebird upgrade: the command', () => {
  let cluster: FirebirdCluster;
  let api: { [K in keyof PluginApi]: ReturnType<typeof vi.fn> };
  let out: string[];
  let errs: string[];
  let captured: string[][];
  let io: PluginIo;
  let checkPods: V1Pod[];
  let volumeOutput: Record<string, string>;

  const running = (name: string, role: string): V1Pod => ({
    metadata: { name, labels: { 'firebird.cloudnative-firebird.io/role': role } },
    spec: { containers: [{ name: 'firebird', image: 'firebirdsql/firebird:5' }] },
    status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] },
  });

  beforeEach(() => {
    cluster = makeCluster({}, { replicationStatus: { primaryPod: 'db-1' } });
    checkPods = [checkPod('ODS 13.1 VERSION 5.0.4', 'ODS 14.0 VERSION 6.0.0')];
    volumeOutput = {
      'db-0': `volume ${10 * GiB} ${5 * GiB}\nfile ${MiB} ${SECURITY_DB}\n`,
      'db-1': `volume ${10 * GiB} ${5 * GiB}\nfile ${GiB} ${DB}\nfile ${MiB} ${SECURITY_DB}\n`,
    };
    const fail = () => Promise.reject(new Error('not expected'));
    api = {
      getCluster: vi.fn().mockImplementation(() => Promise.resolve(cluster)),
      patchCluster: vi.fn().mockResolvedValue(undefined),
      listPods: vi.fn().mockImplementation((_ns, selector: string) =>
        Promise.resolve(selector.startsWith('job-name=') ? checkPods : [running('db-0', 'replica'), running('db-1', 'primary')]),
      ),
      patchPod: vi.fn().mockImplementation(fail),
      deletePod: vi.fn().mockImplementation(fail),
      patchStatefulSet: vi.fn().mockImplementation(fail),
      listBackups: vi.fn().mockResolvedValue([]),
      listScheduledBackups: vi.fn().mockResolvedValue([]),
      patchScheduledBackup: vi.fn().mockImplementation(fail),
      listDatabases: vi.fn().mockResolvedValue([]),
      createBackup: vi.fn().mockImplementation(fail),
      createRestore: vi.fn().mockImplementation(fail),
      createJob: vi.fn().mockResolvedValue(undefined),
      deleteJob: vi.fn().mockResolvedValue(undefined),
      getImageCatalog: vi.fn().mockResolvedValue({ metadata: { name: 'fb' }, spec: { images: [{ major: 5, image: 'firebirdsql/firebird:5' }, { major: 6, image: 'firebirdsql/firebird:6' }] } }),
      listDeployments: vi.fn().mockResolvedValue([]),
      serverVersion: vi.fn().mockResolvedValue('v1'),
      getStatefulSet: vi.fn().mockResolvedValue({ spec: { template: { spec: { containers: [{ name: 'firebird', image: 'firebirdsql/firebird:5' }] } } } }),
      listServices: vi.fn().mockResolvedValue([]),
      listClaims: vi.fn().mockResolvedValue([]),
      listEvents: vi.fn().mockResolvedValue([]),
      readPodLog: vi.fn().mockResolvedValue(''),
    };
    out = [];
    errs = [];
    captured = [];
    let clock = new Date('2026-12-28T10:00:00Z').getTime();
    io = {
      out: (t) => out.push(t),
      err: (t) => errs.push(t),
      kubectl: () => Promise.resolve(0),
      interactive: false,
      now: () => new Date(clock),
      makeDir: () => Promise.resolve(),
      writeFile: () => Promise.resolve(),
      capture: (args) => {
        captured.push(args);
        const pod = args[args.indexOf('exec') + 1];
        return Promise.resolve(volumeOutput[pod] !== undefined ? { code: 0, stdout: volumeOutput[pod], stderr: '' } : { code: 1, stdout: '', stderr: 'error: unable to upgrade connection' });
      },
      sleep: (ms) => {
        clock += ms;
        return Promise.resolve();
      },
    };
  });

  const exec = (...argv: string[]) => run(argv, api as unknown as PluginApi, io, 'prod');

  it('dry run: checks the images in a Job, measures each volume, prints the plan and changes nothing', async () => {
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6', '--context', 'kind')).toBe(0);
    const job = api.createJob.mock.calls[0][1];
    expect(job.spec.template.spec.containers.map((c: { image: string }) => c.image)).toEqual(['firebirdsql/firebird:5', 'firebirdsql/firebird:6']);
    expect(api.deleteJob).toHaveBeenCalledWith('prod', job.metadata.name);
    expect(captured).toHaveLength(2);
    expect(captured[1].slice(0, 9)).toEqual(['--context', 'kind', '-n', 'prod', 'exec', 'db-1', '-c', 'firebird', '--']);
    expect(captured[1]).toContain(DB);
    expect(captured[1]).toContain(SECURITY_DB);
    const text = out.join('\n');
    expect(text).toContain('Change:      spec.imageName: firebirdsql/firebird:5 -> firebirdsql/firebird:6');
    expect(text).toMatch(/db-1\s+primary\s+database 1\.0 GiB, security 1\.0 MiB\s+2\.0 GiB\s+5\.0 GiB\s+ok/);
    expect(text).toContain('Dry run only: --apply makes the change (kubectl firebird upgrade db --image firebirdsql/firebird:6 --apply).');
    expect(api.patchCluster).not.toHaveBeenCalled();
  });

  it('--apply patches spec.imageName once nothing blocks', async () => {
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6', '--apply')).toBe(0);
    expect(api.patchCluster).toHaveBeenCalledWith('prod', 'db', { spec: { imageName: 'firebirdsql/firebird:6' } });
    expect(out.join('\n')).toContain('the operator checks the image again and starts the major upgrade');
  });

  it('refuses --apply, and exits 1 on a dry run, when something blocks', async () => {
    volumeOutput['db-1'] = `volume ${10 * GiB} ${GiB}\nfile ${GiB} ${DB}\n`;
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6')).toBe(1);
    expect(out.join('\n')).toContain('Not ready: resolve what is blocking first.');
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6', '--apply')).toBe(1);
    expect(errs).toContain('error: not applied: resolve what is blocking first');
    expect(api.patchCluster).not.toHaveBeenCalled();
  });

  it('a compatible image is not measured, and applies as a rolling update', async () => {
    checkPods = [checkPod('ODS 13.1 VERSION 5.0.4', 'ODS 13.1 VERSION 5.0.5')];
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:5.0.5', '--apply')).toBe(0);
    expect(captured).toEqual([]);
    expect(out.join('\n')).toContain('the operator checks the image again and rolls it out');
  });

  it('keeps a Job that failed or did not finish, and reports it', async () => {
    checkPods = [checkPod('ODS 13.1 VERSION 5.0.4', undefined, 'ErrImagePull')];
    expect(await exec('upgrade', 'db', '--image', 'nope:6')).toBe(1);
    expect(api.deleteJob).not.toHaveBeenCalled();
    expect(out.join('\n')).toMatch(/Check:\s+failed: nope:6: ErrImagePull \(pull access denied\) \(Job db-upgrade-check-[0-9a-f]{8} kept/);
    out = [];
    checkPods = [];
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6', '--timeout', '30')).toBe(1);
    expect(out.join('\n')).toContain('no result in 30s');
  });

  it('reads a Job an earlier dry run left, and the operator check already decided for the pair', async () => {
    api.createJob.mockRejectedValueOnce(Object.assign(new Error('exists'), { code: 409 }));
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6')).toBe(0);
    expect(api.listPods).toHaveBeenCalledWith('prod', expect.stringMatching(/^job-name=db-upgrade-check-/));
    api.createJob.mockClear();
    cluster.status!.imageCheck = { from: 'firebirdsql/firebird:5', to: 'firebirdsql/firebird:6', phase: 'Upgrade', fromOds: '13.1', toOds: '14.0', fromVersion: '5.0.4', toVersion: '6.0.0' };
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6')).toBe(0);
    expect(api.createJob).not.toHaveBeenCalled();
  });

  it('with an image catalog: --major, resolved from the catalog, patching imageCatalogRef.major', async () => {
    cluster = makeCluster({ imageName: undefined, imageCatalogRef: { name: 'fb', major: 5, kind: 'FirebirdClusterImageCatalog' } }, { image: 'firebirdsql/firebird:5' });
    expect(await exec('upgrade', 'db', '--major', '6', '--apply')).toBe(0);
    expect(api.getImageCatalog).toHaveBeenCalledWith('FirebirdClusterImageCatalog', 'prod', 'fb');
    expect(api.patchCluster).toHaveBeenCalledWith('prod', 'db', { spec: { imageCatalogRef: { major: 6 } } });
    expect(out.join('\n')).toContain('Change:      spec.imageCatalogRef.major: 5 -> 6 (FirebirdClusterImageCatalog fb: firebirdsql/firebird:6)');
    expect(await exec('upgrade', 'db', '--major', '7')).toBe(2);
    expect(errs.pop()).toBe('error: FirebirdClusterImageCatalog fb has no image for Firebird 7');
    expect(await exec('upgrade', 'db', '--image', 'x:6')).toBe(2);
    expect(errs.pop()).toMatch(/takes its image from FirebirdClusterImageCatalog fb: give --major/);
  });

  it('refuses unusable arguments, and has nothing to do for the image the instances run', async () => {
    expect(await exec('upgrade', 'db')).toBe(2);
    expect(errs.pop()).toMatch(/give --image/);
    expect(await exec('upgrade', 'db', '--major', '6')).toBe(2);
    expect(await exec('upgrade', 'db', '--image', 'x:6', '--rate', '0')).toBe(2);
    expect(errs.pop()).toBe('error: --rate must be a number above 0, up to 100000, got 0');
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:5')).toBe(0);
    expect(out.pop()).toBe('cluster db already runs firebirdsql/firebird:5: nothing to change');
    expect(api.createJob).not.toHaveBeenCalled();
  });

  it('names a volume it cannot reach, without blocking', async () => {
    delete volumeOutput['db-0'];
    expect(await exec('upgrade', 'db', '--image', 'firebirdsql/firebird:6')).toBe(0);
    expect(out.join('\n')).toContain('db-0 could not be measured (error: unable to upgrade connection): check its free space by hand');
  });
});
