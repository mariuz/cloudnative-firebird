import { describe, it, expect, vi, Mock } from 'vitest';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, utimesSync, writeFileSync } from 'fs';
import { createServer } from 'net';
import { fakeSegmentServer } from './helpers/segment-auth';
import { startSegmentServer } from './helpers/segment-server';
import { agentBin } from './helpers/implementations';
import { tmpdir } from 'os';
import { join } from 'path';
import { KubeConfig, V1Pod } from '@kubernetes/client-node';
import { computeLag, journalBehind, parseArchived, parseDiverged, parsePosition, SegmentClient, segmentRetention } from '../src/utils/replication-lag';
import { maxSegmentRetentionHours, RESEED_ANNOTATION } from '../src/utils/replication';
import { REPLICATION_LAG_ANNOTATION } from '../src/utils/routing';
import { FirebirdClusterController } from '../src/controllers/firebirdcluster.controller';
import { FirebirdCluster } from '../src/types';
import { metrics } from '../src/utils/metrics';

describe('replication lag computation', () => {
  const archived = parseArchived(['10 300', '12 60', '11 120', '.'].filter((l) => l !== '.'));

  it('parses ARCHIVED and POSITION replies', () => {
    expect(archived.map((s) => s.sequence)).toEqual([10, 11, 12]);
    expect(parsePosition(['OK 11 4096 1'])).toEqual({ sequence: 11, pending: 1 });
    expect(() => parsePosition(['ERR no replica control file'])).toThrow(/no replica control file/);
    expect(() => parsePosition([])).toThrow(/empty/);
  });

  it("parses a replica's DIVERGED reply", () => {
    expect(parseDiverged(['OK 41 db-0-1700000000 db-2-1700000500'])).toEqual({
      segment: 41,
      timeline: 'db-0-1700000000',
      primaryTimeline: 'db-2-1700000500',
    });
    expect(parseDiverged(['OK none'])).toBeUndefined();
    // an agent without the request
    expect(parseDiverged(['ERR bad request'])).toBeUndefined();
    expect(parseDiverged([])).toBeUndefined();
    expect(() => parseArchived(['ERR unauthorized'])).toThrow(/unauthorized/);
  });

  it('counts the archived segments after the applied one and the age of the oldest', () => {
    expect(computeLag(archived, 12)).toEqual({ lagSegments: 0, lagSeconds: 0 });
    expect(computeLag(archived, 11)).toEqual({ lagSegments: 1, lagSeconds: 60 });
    expect(computeLag(archived, 9)).toEqual({ lagSegments: 3, lagSeconds: 300 });
    expect(computeLag([], 5)).toEqual({ lagSegments: 0, lagSeconds: 0 });
  });

  it('keeps segments from the lowest applied position, remembering replicas that are not ready', () => {
    const measured = [
      { name: 'db-1', appliedSequence: 40 },
      { name: 'db-2', error: 'connect ECONNREFUSED' },
    ];
    // db-2 cannot be measured now: its last known position holds the floor back
    expect(
      segmentRetention({
        replicaNames: ['db-1', 'db-2'],
        measured,
        previous: { floorSequence: 30, replicas: [{ name: 'db-1', appliedSequence: 35 }, { name: 'db-2', appliedSequence: 31 }] },
      }),
    ).toEqual({ floorSequence: 31, replicas: [{ name: 'db-1', appliedSequence: 40 }, { name: 'db-2', appliedSequence: 31 }] });
    // scaled away or promoted: dropped; never measured (being seeded): does not hold the floor
    expect(
      segmentRetention({
        replicaNames: ['db-1', 'db-3'],
        measured,
        previous: { replicas: [{ name: 'db-2', appliedSequence: 31 }, { name: 'db-0', appliedSequence: 10 }] },
      }),
    ).toEqual({ floorSequence: 40, replicas: [{ name: 'db-1', appliedSequence: 40 }] });
    expect(segmentRetention({ replicaNames: ['db-1'], measured: [] })).toEqual({});
  });

  it('caps unapplied segments at maxSegmentRetentionHours, never below segmentRetentionHours', () => {
    const c = (replication: FirebirdCluster['spec']['replication']): FirebirdCluster => ({
      apiVersion: 'firebird.cloudnative-firebird.io/v1',
      kind: 'FirebirdCluster',
      metadata: { name: 'db' },
      spec: { instances: 2, storage: { size: '1Gi' }, replication },
    });
    expect(maxSegmentRetentionHours(c({ enabled: true }))).toBe(168);
    expect(maxSegmentRetentionHours(c({ enabled: true, maxSegmentRetentionHours: 48 }))).toBe(48);
    expect(maxSegmentRetentionHours(c({ enabled: true, segmentRetentionHours: 200 }))).toBe(200);
    expect(maxSegmentRetentionHours(c({ enabled: true, segmentRetentionHours: 72, maxSegmentRetentionHours: 24 }))).toBe(72);
  });

  it('segmentRequest signs the request and reads the reply up to the terminator', async () => {
    const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
      '../src/utils/replication-lag',
    );
    const received: string[] = [];
    const server = fakeSegmentServer((request, sock, raw) => {
      received.push(raw);
      expect(request).toBe('ARCHIVED');
      sock.end('10 30\n11 5\n.\n');
    }, 'tok');
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    try {
      expect(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED')).toEqual(['10 30', '11 5']);
      expect(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED')).toEqual(['10 30', '11 5']);
      // the password is never sent, and each request has its own nonce
      expect(received.every((r) => r.startsWith('SIG1 ') && !r.includes('tok'))).toBe(true);
      expect(new Set(received.map((r) => r.split(' ')[2])).size).toBe(2);
      await expect(segmentRequest('127.0.0.1', 1, 'tok ARCHIVED', 500)).rejects.toThrow();
    } finally {
      server.close();
    }
  });

  it('segmentRequest signs every request, without a probe, and never sends the password', async () => {
    const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
      '../src/utils/replication-lag',
    );
    const received: string[] = [];
    const server = createServer((sock) =>
      sock.once('data', (d) => {
        received.push(d.toString());
        sock.end('OK primary\n');
      }),
    );
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    try {
      expect(await segmentRequest('127.0.0.1', port, 'tok POSITION')).toEqual(['OK primary']);
      expect(await segmentRequest('127.0.0.1', port, 'tok POSITION')).toEqual(['OK primary']);
      // one connection per request, each signed
      expect(received).toHaveLength(2);
      for (const line of received) {
        expect(line).toMatch(/^SIG1 \d+ [0-9a-f]{32} [0-9a-f]{64} POSITION\n$/);
        expect(line).not.toContain('tok');
      }
    } finally {
      server.close();
    }
  });
});

describe.runIf(agentBin)('the segment server: ARCHIVED', () => {
  it('lists the sequence and age of every archived segment', async () => {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    const segment = (name: string, seq: number, ageSeconds: number) => {
      const header = Buffer.alloc(48);
      header.write('FBCHANGELOG', 0, 'latin1');
      header.writeBigUInt64LE(BigInt(seq), 32);
      header.writeBigUInt64LE(48n, 40);
      const path = join(root, 'archive', name);
      writeFileSync(path, header);
      const t = Date.now() / 1000 - ageSeconds;
      utimesSync(path, t, t);
    };
    segment('mydb.fdb.journal-000000007', 7, 120);
    segment('mydb.fdb.journal-000000008', 8, 30);
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: join(root, 'mydb.fdb'),
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      const reply = parseArchived(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED'));
      expect(reply.map((s) => s.sequence)).toEqual([7, 8]);
      expect(reply[0].ageSeconds).toBeGreaterThanOrEqual(119);
      expect(reply[1].ageSeconds).toBeLessThan(60);
      expect(await segmentRequest('127.0.0.1', port, 'wrong ARCHIVED')).toEqual(['ERR unauthorized (signature)']);
    } finally {
      child.kill();
    }
  });
});

/**
 * The agent prunes the archive in a thread that starts with the server (agent/fb-agent/src/background.rs),
 * beside the requests: the tests give its first round a moment before they look at the archive
 */
const firstPrune = () => new Promise((resolve) => setTimeout(resolve, 500));

describe.runIf(agentBin)('the segment server: RETAIN and pruning', () => {
  it('keeps segments replicas have not applied past the retention age, up to the maximum', async () => {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    const segment = (seq: number, ageSeconds: number) => {
      const header = Buffer.alloc(48);
      header.write('FBCHANGELOG', 0, 'latin1');
      header.writeBigUInt64LE(BigInt(seq), 32);
      header.writeBigUInt64LE(48n, 40);
      const path = join(root, 'archive', `mydb.fdb.journal-${String(seq).padStart(9, '0')}`);
      writeFileSync(path, header);
      const t = Date.now() / 1000 - ageSeconds;
      utimesSync(path, t, t);
    };
    segment(7, 7200); // past the maximum retention: deleted even though a replica needs it
    segment(8, 120); // past the retention age, applied by every replica: deleted
    segment(9, 120); // past the retention age, not applied by a replica yet: kept
    segment(10, 10); // within the retention age: kept
    // the floor survives a restart of the primary's segment server
    writeFileSync(join(root, 'repl', 'retain-floor'), '8\n');
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: join(root, 'mydb.fdb'),
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
      SEGMENT_RETENTION_SECONDS: '60',
      SEGMENT_MAX_RETENTION_SECONDS: '3600',
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      // after the prune at startup
      await firstPrune();
      const archived = parseArchived(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED'));
      expect(archived.map((s) => s.sequence)).toEqual([9, 10]);

      const floor = () => readFileSync(join(root, 'repl', 'retain-floor'), 'utf8');
      expect(await segmentRequest('127.0.0.1', port, 'tok RETAIN 9')).toEqual(['OK']);
      expect(floor()).toBe('9\n');
      expect(await segmentRequest('127.0.0.1', port, 'tok RETAIN none')).toEqual(['OK']);
      expect(existsSync(join(root, 'repl', 'retain-floor'))).toBe(false);
      expect(await segmentRequest('127.0.0.1', port, 'tok RETAIN -1')).toEqual(['ERR bad request']);
      expect(await segmentRequest('127.0.0.1', port, 'wrong RETAIN 9')).toEqual(['ERR unauthorized (signature)']);
    } finally {
      child.kill();
    }
  });
});

describe.runIf(agentBin)('the segment server: keeps the segments after the offline seed', () => {
  it('without a replica floor, the segments after the bootstrap seed are kept, up to the maximum', async () => {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    const segment = (seq: number, ageSeconds: number) => {
      const header = Buffer.alloc(48);
      header.write('FBCHANGELOG', 0, 'latin1');
      header.writeBigUInt64LE(BigInt(seq), 32);
      header.writeBigUInt64LE(48n, 40);
      const path = join(root, 'archive', `mydb.fdb.journal-${String(seq).padStart(9, '0')}`);
      writeFileSync(path, header);
      const t = Date.now() / 1000 - ageSeconds;
      utimesSync(path, t, t);
    };
    segment(7, 120); // up to the seed: not needed by a replica seeded from it
    segment(9, 120); // after the seed: kept
    segment(10, 7200); // past the maximum retention: deleted anyway
    writeFileSync(join(root, 'repl', 'bootstrap-seed.fdb'), 'seed');
    writeFileSync(join(root, 'repl', 'bootstrap-seed.seq'), '8\n');
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: join(root, 'mydb.fdb'),
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
      SEGMENT_RETENTION_SECONDS: '60',
      SEGMENT_MAX_RETENTION_SECONDS: '3600',
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      await firstPrune();
      const archived = parseArchived(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED'));
      expect(archived.map((s) => s.sequence)).toEqual([9]);
    } finally {
      child.kill();
    }
  });
});

describe('a journal behind the replicas', () => {
  const seg = (sequence: number) => ({ sequence, ageSeconds: 1 });
  it('lists the replicas that applied a later segment than the primary archived', () => {
    expect(journalBehind([seg(3), seg(5)], [{ name: 'db-1', appliedSequence: 62 }, { name: 'db-2', appliedSequence: 5 }, { name: 'db-3', error: 'x' }])).toEqual({
      lastArchived: 5,
      ahead: [{ name: 'db-1', appliedSequence: 62 }],
    });
  });
  it('says nothing while replicas follow, or while nothing is archived (right after a promotion)', () => {
    expect(journalBehind([seg(63)], [{ name: 'db-1', appliedSequence: 62 }, { name: 'db-2', appliedSequence: 63 }])).toBeUndefined();
    expect(journalBehind([], [{ name: 'db-1', appliedSequence: 62 }])).toBeUndefined();
  });
});

describe('replication lag reconciliation', () => {
  const cluster: FirebirdCluster = {
    apiVersion: 'firebird.cloudnative-firebird.io/v1',
    kind: 'FirebirdCluster',
    metadata: { name: 'db', namespace: 'prod', uid: 'c' },
    spec: { instances: 3, storage: { size: '1Gi' }, replication: { enabled: true } },
  };
  const pod = (name: string, annotations: Record<string, string> = {}): V1Pod => ({
    metadata: { name, uid: `u-${name}`, annotations },
    status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'True' }] },
  });

  function setup(pods: V1Pod[], replies: Record<string, string[] | Error>, overrides: Record<string, Mock> = {}) {
    const notFound = Object.assign(new Error('Not Found'), { code: 404 });
    const api: Record<string, Mock> = {
      listNamespacedPod: vi.fn().mockResolvedValue({ items: pods }),
      readNamespacedLease: vi.fn().mockResolvedValue({ spec: { holderIdentity: 'db-0' } }),
      readNamespacedConfigMap: vi.fn().mockResolvedValue({ data: {} }),
      ...overrides,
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
    const client: SegmentClient = vi.fn(async (host: string, _port: number, line: string) => {
      const words = line.split(' ');
      // "DB <file> <request>": keyed "<pod> DB <file> <request>"
      const reply = replies[`${host.split('.')[0]} ${words[1] === 'DB' ? words.slice(1, 4).join(' ') : words[1]}`];
      if (reply instanceof Error) throw reply;
      return reply ?? [];
    });
    const status = () => {
      const c = fn('patchNamespacedCustomObjectStatus').mock.calls;
      return c[c.length - 1][0].body[0].value;
    };
    return { controller: new FirebirdClusterController(kubeConfig, client), fn, client, status };
  }

  it('measures each replica, publishes the lag annotation and reports it in status', async () => {
    const s = setup([pod('db-0'), pod('db-1'), pod('db-2', { [REPLICATION_LAG_ANNOTATION]: '99' })], {
      'db-0 ARCHIVED': ['20 400', '21 90', '22 10'],
      'db-1 POSITION': ['OK 22 100 0'],
      'db-2 POSITION': ['OK 20 100 2'],
    });
    await s.controller.reconcile(cluster);
    // the segment servers are reached by their fully qualified names, with the SYSDBA password
    expect(s.client).toHaveBeenCalledWith('db-0.db-headless.prod.svc', 3051, 'masterkey ARCHIVED');
    const annotations = Object.fromEntries(
      s.fn('patchNamespacedPod').mock.calls
        .filter((c) => c[0].body?.metadata?.annotations)
        .map((c) => [c[0].name, c[0].body.metadata.annotations[REPLICATION_LAG_ANNOTATION]]),
    );
    expect(annotations).toEqual({ 'db-1': '0', 'db-2': '90' });
    expect(s.status().replicationStatus).toMatchObject({
      primaryPod: 'db-0',
      lastArchivedSequence: 22,
      replicas: [
        { name: 'db-1', appliedSequence: 22, pendingSegments: 0, lagSegments: 0, lagSeconds: 0 },
        { name: 'db-2', appliedSequence: 20, pendingSegments: 2, lagSegments: 2, lagSeconds: 90 },
      ],
    });
    // and exported as Prometheus metrics
    const exported = metrics.render();
    expect(exported).toContain('firebird_replication_lag_seconds{namespace="prod",cluster="db",pod="db-2"} 90\n');
    expect(exported).toContain('firebird_replication_lag_segments{namespace="prod",cluster="db",pod="db-1"} 0\n');
    expect(exported).toMatch(/firebird_operator_reconciles_total\{namespace="prod",cluster="db",result="success"\} \d+/);
  });

  it('measures the replicated declarative databases too, and exports them with a database label', async () => {
    const annotated: FirebirdCluster = {
      ...cluster,
      metadata: { ...cluster.metadata },
    };
    const sales = {
      metadata: { name: 'sales', namespace: 'prod' },
      spec: { clusterName: 'db' },
      status: { instances: [{ name: 'db-0', volume: 'v' }] },
    };
    const s = setup(
      [pod('db-0'), pod('db-1'), pod('db-2')],
      {
        'db-0 ARCHIVED': ['22 10'],
        'db-1 POSITION': ['OK 22 100 0'],
        'db-2 POSITION': ['OK 22 100 0'],
        'db-0 DB sales.fdb ARCHIVED': ['7 300', '8 30'],
        'db-1 DB sales.fdb POSITION': ['OK 8 50 0'],
        'db-2 DB sales.fdb POSITION': ['OK 6 50 1'],
      },
      {
        listNamespacedCustomObject: vi.fn(async ({ plural }: { plural: string }) => ({ items: plural === 'firebirddatabases' ? [sales] : [] })),
      },
    );
    await s.controller.reconcile(annotated);
    expect(s.client).toHaveBeenCalledWith('db-0.db-headless.prod.svc', 3051, 'masterkey DB sales.fdb ARCHIVED');
    expect(s.status().replicatedDatabases).toEqual(['sales.fdb']);
    expect(s.status().replicationStatus.replicas).toMatchObject([
      { name: 'db-1', lagSegments: 0, databases: [{ database: 'sales.fdb', appliedSequence: 8, lagSegments: 0, lagSeconds: 0 }] },
      { name: 'db-2', lagSegments: 0, databases: [{ database: 'sales.fdb', appliedSequence: 6, pendingSegments: 1, lagSegments: 2, lagSeconds: 300 }] },
    ]);
    const exported = metrics.render();
    expect(exported).toContain('firebird_replication_lag_seconds{namespace="prod",cluster="db",pod="db-2",database="sales.fdb"} 300\n');
    expect(exported).toContain('firebird_replication_lag_seconds{namespace="prod",cluster="db",pod="db-2"} 0\n');
  });

  it('sends the primary the lowest applied segment, remembering replicas that are not ready', async () => {
    const s = setup([pod('db-0'), pod('db-1'), { ...pod('db-2'), status: { phase: 'Running', conditions: [{ type: 'Ready', status: 'False' }] } }], {
      'db-0 ARCHIVED': ['20 400', '21 90', '22 10'],
      'db-0 RETAIN': ['OK'],
      'db-1 POSITION': ['OK 22 100 0'],
    });
    await s.controller.reconcile({
      ...cluster,
      status: { replicationStatus: { segmentRetention: { floorSequence: 18, replicas: [{ name: 'db-1', appliedSequence: 21 }, { name: 'db-2', appliedSequence: 18 }] } } },
    });
    expect(s.client).toHaveBeenCalledWith('db-0.db-headless.prod.svc', 3051, 'masterkey RETAIN 18');
    expect(s.status().replicationStatus.segmentRetention).toEqual({
      floorSequence: 18,
      replicas: [{ name: 'db-1', appliedSequence: 22 }, { name: 'db-2', appliedSequence: 18 }],
    });
  });

  it('keeps the floor when the primary cannot be reached, and clears it without replicas', async () => {
    const previous = { segmentRetention: { floorSequence: 18, replicas: [{ name: 'db-1', appliedSequence: 18 }] } };
    const down = setup([pod('db-0'), pod('db-1')], { 'db-0 ARCHIVED': new Error('connect ECONNREFUSED') });
    await down.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 }, status: { replicationStatus: previous } });
    expect(down.status().replicationStatus.segmentRetention).toEqual(previous.segmentRetention);

    const single = setup([pod('db-0')], { 'db-0 RETAIN': ['OK'] });
    await single.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 1 }, status: { replicationStatus: previous } });
    expect(single.client).toHaveBeenCalledWith('db-0.db-headless.prod.svc', 3051, 'masterkey RETAIN none');
    expect(single.status().replicationStatus.segmentRetention).toBeUndefined();
  });

  it('warns when replicas applied past what the primary archived (a journal restarted below them)', async () => {
    const s = setup([pod('db-0'), pod('db-1'), pod('db-2')], {
      'db-0 ARCHIVED': ['1 20', '5 5'],
      'db-1 POSITION': ['OK 62 100 0'],
      'db-2 POSITION': ['OK 5 100 0'],
    });
    await s.controller.reconcile(cluster);
    const warnings = s.fn('createNamespacedEvent').mock.calls.map((c) => c[0].body).filter((e) => e.reason === 'JournalBehindReplicas');
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatchObject({ type: 'Warning' });
    expect(warnings[0].message).toBe(
      'the journal of the primary db-0 is at segment 5, behind what db-1 (62) applied: they skip its new segments as applied already; re-seeding them',
    );
    // re-seeded as with the annotation; the replica that follows is left alone
    const reseeds = s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].body?.metadata?.annotations?.[RESEED_ANNOTATION]);
    expect(reseeds.map((c) => [c[0].name, c[0].body.metadata.annotations[RESEED_ANNOTATION]])).toEqual([['db-1', 'true']]);
    // in status, the gauge (both replicas) and the re-seed counter
    expect(s.status().replicationStatus.replicas).toMatchObject([
      { name: 'db-1', appliedSequence: 62, aheadOfPrimary: true },
      { name: 'db-2', appliedSequence: 5 },
    ]);
    expect(s.status().replicationStatus.replicas[1].aheadOfPrimary).toBeUndefined();
    const exported = metrics.render();
    expect(exported).toContain('firebird_replication_ahead_of_primary{namespace="prod",cluster="db",pod="db-1"} 1\n');
    expect(exported).toContain('firebird_replication_ahead_of_primary{namespace="prod",cluster="db",pod="db-2"} 0\n');
    expect(exported).toContain('# TYPE firebird_replication_ahead_reseeds_total counter');
    expect(exported).toMatch(/firebird_replication_ahead_reseeds_total\{namespace="prod",cluster="db",pod="db-1"\} [1-9]/);
    expect(exported).not.toContain('firebird_replication_ahead_reseeds_total{namespace="prod",cluster="db",pod="db-2"}');
  });

  it('does not take a segment archived while the replicas were measured for a journal behind them', async () => {
    const s = setup([pod('db-0'), pod('db-1')], { 'db-1 POSITION': ['OK 22 100 0'] });
    let lists = 0;
    const inner = s.client as Mock;
    const base = inner.getMockImplementation()!;
    inner.mockImplementation(async (host: string, port: number, line: string) =>
      line.endsWith(' ARCHIVED') ? (++lists === 1 ? ['21 10'] : ['21 10', '22 0']) : base(host, port, line),
    );
    await s.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } });
    expect(lists).toBe(2);
    expect(s.fn('createNamespacedEvent').mock.calls.some((c) => c[0].body.reason === 'JournalBehindReplicas')).toBe(false);
    expect(s.fn('patchNamespacedPod').mock.calls.some((c) => c[0].body?.metadata?.annotations?.[RESEED_ANNOTATION])).toBe(false);
  });

  it('leaves a replica already annotated for a re-seed as it is', async () => {
    const s = setup([pod('db-0'), pod('db-1', { [RESEED_ANNOTATION]: 'true' })], {
      'db-0 ARCHIVED': ['5 5'],
      'db-1 POSITION': ['OK 62 100 0'],
    });
    await s.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } });
    const reseeds = s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].name === 'db-1' && c[0].body?.metadata?.annotations?.[RESEED_ANNOTATION]);
    expect(reseeds).toEqual([]);
  });

  it('drops the annotation of a replica that cannot be measured', async () => {
    const s = setup([pod('db-0'), pod('db-1', { [REPLICATION_LAG_ANNOTATION]: '5' })], {
      'db-0 ARCHIVED': ['20 5'],
      'db-1 POSITION': new Error('connect ECONNREFUSED'),
    });
    await s.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } });
    const patch = s.fn('patchNamespacedPod').mock.calls.find((c) => c[0].body?.metadata?.annotations);
    expect(patch?.[0]).toMatchObject({ name: 'db-1', body: { metadata: { annotations: { [REPLICATION_LAG_ANNOTATION]: null } } } });
    expect(s.status().replicationStatus.replicas).toEqual([{ name: 'db-1', error: 'connect ECONNREFUSED' }]);
  });

  it('skips a replica deleted while it was measured (re-created by a restart), but not other errors', async () => {
    const replies = { 'db-0 ARCHIVED': ['20 5'], 'db-1 POSITION': ['OK 20 0 0'] };
    // the pod was listed, then deleted before its annotation was written: every pod patch is a 404
    const gone = vi.fn().mockRejectedValue(Object.assign(new Error('pods "db-1" not found'), { code: 404 }));
    const s = setup([pod('db-0'), pod('db-1', { [REPLICATION_LAG_ANNOTATION]: '7' })], replies, { patchNamespacedPod: gone });
    await s.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } });
    expect(gone.mock.calls.some((c) => c[0].name === 'db-1' && c[0].body?.metadata?.annotations)).toBe(true);
    expect(s.fn('createNamespacedEvent').mock.calls.some((c) => c[0].body.reason === 'ReconcileFailed')).toBe(false);
    expect(s.status().replicationStatus.replicas).toMatchObject([{ name: 'db-1', appliedSequence: 20 }]);

    const forbidden = vi.fn().mockRejectedValue(Object.assign(new Error('forbidden'), { code: 403 }));
    const t = setup([pod('db-0'), pod('db-1', { [REPLICATION_LAG_ANNOTATION]: '7' })], replies, { patchNamespacedPod: forbidden });
    await expect(t.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } })).rejects.toThrow('forbidden');
  });

  it("re-seeds a replica whose segments diverged from the primary's timeline", async () => {
    const s = setup([pod('db-0'), pod('db-1'), pod('db-2')], {
      'db-0 ARCHIVED': ['40 20', '45 5'],
      'db-1 POSITION': ['OK 41 100 0'],
      'db-1 DIVERGED': ['OK 41 db-0-1700000000 db-2-1700000500'],
      'db-2 POSITION': ['OK 45 100 0'],
      'db-2 DIVERGED': ['OK none'],
    });
    await s.controller.reconcile(cluster);
    expect(s.client).toHaveBeenCalledWith('db-1.db-headless.prod.svc', 3051, 'masterkey DIVERGED');
    const warnings = s.fn('createNamespacedEvent').mock.calls.map((c) => c[0].body).filter((e) => e.reason === 'ReplicaDiverged');
    expect(warnings).toHaveLength(1);
    expect(warnings[0]).toMatchObject({ type: 'Warning' });
    expect(warnings[0].message).toBe(
      "db-1 holds changes the primary db-0 does not have (its segment 41 is of timeline db-0-1700000000, the primary's is of db-2-1700000500): " +
        "a lost primary's, applied before a failover; re-seeding it",
    );
    // the journal is not behind it: only the timeline tells
    expect(s.fn('createNamespacedEvent').mock.calls.some((c) => c[0].body.reason === 'JournalBehindReplicas')).toBe(false);
    const reseeds = s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].body?.metadata?.annotations?.[RESEED_ANNOTATION]);
    expect(reseeds.map((c) => [c[0].name, c[0].body.metadata.annotations[RESEED_ANNOTATION]])).toEqual([['db-1', 'true']]);
    expect(s.status().replicationStatus.replicas).toMatchObject([
      { name: 'db-1', appliedSequence: 41, diverged: { segment: 41, timeline: 'db-0-1700000000', primaryTimeline: 'db-2-1700000500' } },
      { name: 'db-2', appliedSequence: 45 },
    ]);
    expect(s.status().replicationStatus.replicas[1].diverged).toBeUndefined();
    const exported = metrics.render();
    expect(exported).toContain('firebird_replication_diverged{namespace="prod",cluster="db",pod="db-1"} 1\n');
    expect(exported).toContain('firebird_replication_diverged{namespace="prod",cluster="db",pod="db-2"} 0\n');
    expect(exported).toMatch(/firebird_replication_diverged_reseeds_total\{namespace="prod",cluster="db",pod="db-1"\} [1-9]/);
    expect(exported).not.toContain('firebird_replication_diverged_reseeds_total{namespace="prod",cluster="db",pod="db-2"}');
  });

  it("re-seeds a replica whose declarative database diverged, and leaves one annotated already", async () => {
    const sales = {
      metadata: { name: 'sales', namespace: 'prod' },
      spec: { clusterName: 'db' },
      status: { instances: [{ name: 'db-0', volume: 'v' }] },
    };
    const s = setup(
      [pod('db-0'), pod('db-1'), pod('db-2', { [RESEED_ANNOTATION]: 'true' })],
      {
        'db-0 ARCHIVED': ['22 10'],
        'db-1 POSITION': ['OK 22 100 0'],
        'db-2 POSITION': ['OK 22 100 0'],
        'db-0 DB sales.fdb ARCHIVED': ['7 300', '9 30'],
        'db-1 DB sales.fdb POSITION': ['OK 8 50 0'],
        'db-1 DB sales.fdb DIVERGED': ['OK 8 db-0-1 db-1-2'],
        'db-2 DB sales.fdb POSITION': ['OK 8 50 0'],
        'db-2 DB sales.fdb DIVERGED': ['OK 8 db-0-1 db-1-2'],
      },
      {
        listNamespacedCustomObject: vi.fn(async ({ plural }: { plural: string }) => ({ items: plural === 'firebirddatabases' ? [sales] : [] })),
      },
    );
    await s.controller.reconcile(cluster);
    expect(s.client).toHaveBeenCalledWith('db-1.db-headless.prod.svc', 3051, 'masterkey DB sales.fdb DIVERGED');
    const warnings = s.fn('createNamespacedEvent').mock.calls.map((c) => c[0].body).filter((e) => e.reason === 'ReplicaDiverged');
    expect(warnings.map((e) => e.message)).toEqual([
      "db-1 holds changes the primary db-0 does not have (sales.fdb: its segment 8 is of timeline db-0-1, the primary's is of db-1-2): " +
        "a lost primary's, applied before a failover; re-seeding it",
    ]);
    const reseeds = s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].body?.metadata?.annotations?.[RESEED_ANNOTATION]);
    expect(reseeds.map((c) => c[0].name)).toEqual(['db-1']);
    expect(s.status().replicationStatus.replicas[0]).toMatchObject({
      name: 'db-1',
      databases: [{ database: 'sales.fdb', diverged: { segment: 8, timeline: 'db-0-1', primaryTimeline: 'db-1-2' } }],
    });
    expect(s.status().replicationStatus.replicas[0].diverged).toBeUndefined();
    expect(metrics.render()).toContain('firebird_replication_diverged{namespace="prod",cluster="db",pod="db-1"} 1\n');
  });

  it('does not patch an unchanged annotation, and skips measuring without replicas', async () => {
    const s = setup([pod('db-0'), pod('db-1', { [REPLICATION_LAG_ANNOTATION]: '0' })], {
      'db-0 ARCHIVED': ['20 5'],
      'db-1 POSITION': ['OK 20 0 0'],
    });
    await s.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 2 } });
    expect(s.fn('patchNamespacedPod').mock.calls.filter((c) => c[0].body?.metadata?.annotations)).toEqual([]);

    const single = setup([pod('db-0')], {});
    await single.controller.reconcile({ ...cluster, spec: { ...cluster.spec, instances: 1 } });
    expect(single.client).not.toHaveBeenCalled();
  });
});

describe.runIf(agentBin)('the segment server: pruneAppliedSegments', () => {
  /** Starts the real segment server on young segments 7..11 with the given floor files and env */
  async function archivedAfterStartup(options: { floor?: string; uploaded?: string; env: Record<string, string> }) {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    for (const seq of [7, 8, 9, 10, 11]) {
      const header = Buffer.alloc(48);
      header.write('FBCHANGELOG', 0, 'latin1');
      header.writeBigUInt64LE(BigInt(seq), 32);
      header.writeBigUInt64LE(48n, 40);
      writeFileSync(join(root, 'archive', `mydb.fdb.journal-${String(seq).padStart(9, '0')}`), header);
    }
    if (options.floor) writeFileSync(join(root, 'repl', 'retain-floor'), options.floor);
    if (options.uploaded) writeFileSync(join(root, 'repl', 'uploaded-floor'), options.uploaded);
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: join(root, 'mydb.fdb'),
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
      SEGMENT_RETENTION_SECONDS: '86400',
      SEGMENT_MAX_RETENTION_SECONDS: '604800',
      ...options.env,
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      await firstPrune();
      const sequences = parseArchived(await segmentRequest('127.0.0.1', port, 'tok ARCHIVED')).map((s) => s.sequence);
      expect(await segmentRequest('127.0.0.1', port, 'tok UPLOADED 12')).toEqual(['OK']);
      expect(readFileSync(join(root, 'repl', 'uploaded-floor'), 'utf8')).toBe('12\n');
      expect(await segmentRequest('127.0.0.1', port, 'tok UPLOADED x')).toEqual(['ERR bad request']);
      return sequences;
    } finally {
      child.kill();
    }
  }

  it('deletes young segments below the replicas\' floor that the archive Job has uploaded', async () => {
    // floor 10: segment 10 may be partly applied; uploaded up to 8
    expect(
      await archivedAfterStartup({ floor: '10\n', uploaded: '8\n', env: { PRUNE_APPLIED: 'true', ARCHIVE_UPLOAD: 'true' } }),
    ).toEqual([9, 10, 11]);
    // nothing reported as uploaded yet: nothing goes early
    expect(await archivedAfterStartup({ floor: '10\n', env: { PRUNE_APPLIED: 'true', ARCHIVE_UPLOAD: 'true' } })).toEqual([
      7, 8, 9, 10, 11,
    ]);
  });

  it('without an archive upload only the floor counts; without the option or a floor nothing goes early', async () => {
    expect(await archivedAfterStartup({ floor: '10\n', env: { PRUNE_APPLIED: 'true' } })).toEqual([10, 11]);
    expect(await archivedAfterStartup({ floor: '10\n', env: {} })).toEqual([7, 8, 9, 10, 11]);
    expect(await archivedAfterStartup({ env: { PRUNE_APPLIED: 'true' } })).toEqual([7, 8, 9, 10, 11]);
  });
});

describe.runIf(agentBin)('the segment server: HEADER', () => {
  // header page: ODS version at 18, then hdr_end and the clumps (66 / 128 in ODS 13, 36 / 148 in ODS 14)
  const page = (ods: number, seq?: number) => {
    const [endAt, start] = ods === 14 ? [36, 148] : [66, 128];
    const p = Buffer.alloc(8192);
    p[0] = 1;
    p.writeUInt16LE(8192, 16);
    p.writeUInt16LE(0x8000 | ods, 18);
    let at = start;
    p[at] = 6; // HDR_difference_file, skipped
    p[at + 1] = 3;
    at += 5;
    if (seq !== undefined) {
      p[at] = 11;
      p[at + 1] = 8;
      p.writeBigUInt64LE(BigInt(seq), at + 2);
      at += 10;
    }
    p[at] = 0;
    p.writeUInt16LE(at, endAt);
    return p;
  };

  it('reads the replication sequence from the header page of either layout', async () => {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    const db = join(root, 'mydb.fdb');
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: db,
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      const header = () => segmentRequest('127.0.0.1', port, 'tok HEADER');
      writeFileSync(db, page(13, 53));
      expect(await header()).toEqual(['OK 53']);
      writeFileSync(db, page(14, 4242));
      expect(await header()).toEqual(['OK 4242']);
      writeFileSync(db, page(14));
      expect(await header()).toEqual(['OK 0']);
      writeFileSync(db, page(15, 1));
      expect((await header())[0]).toMatch(/^ERR cannot read the header/);
    } finally {
      child.kill();
    }
  });
});

describe.runIf(agentBin)('the segment server: PLAN', () => {
  /** A journal segment with [transaction, flags] blocks (BEGIN 1, END 2) */
  const segment = (seq: number, blocks: Array<[number, number]>) => {
    const body = Buffer.concat(
      blocks.map(([tra, flags]) => {
        const b = Buffer.alloc(19);
        b.writeBigUInt64LE(BigInt(tra), 0);
        b.writeUInt16LE(flags, 10);
        b.writeUInt32LE(3, 12);
        return b;
      }),
    );
    const h = Buffer.alloc(48);
    h.write('FBCHANGELOG', 0, 'latin1');
    h.writeBigUInt64LE(BigInt(seq), 32);
    h.writeBigUInt64LE(BigInt(48 + body.length), 40);
    return Buffer.concat([h, body]);
  };

  it('reports first segments, ids after the next transaction, and whether each block begins it', async () => {
    const root = mkdtempSync(join(tmpdir(), 'segsrv-'));
    for (const d of ['archive', 'source', 'repl']) mkdirSync(join(root, d));
    // segment 1 was pruned: 7 began there, so its first archived block (segment 2) does not begin it
    writeFileSync(join(root, 'archive', 'db.fdb.journal-000000002'), segment(2, [[7, 0], [12, 1], [5, 3]]));
    writeFileSync(join(root, 'archive', 'db.fdb.journal-000000003'), segment(3, [[12, 0], [41, 1], [30, 1]]));
    writeFileSync(join(root, 'archive', 'db.fdb.journal-000000004'), segment(4, [[50, 1]]));
    writeFileSync(join(root, 'repl', 'primary'), 'db-0.db-headless\n');
    const { child, port } = await startSegmentServer({
      ARCHIVE_DIR: join(root, 'archive'),
      DATABASE_PATH: join(root, 'db.fdb'),
      SOURCE_DIR: join(root, 'source'),
      REPLICATION_DIR: join(root, 'repl'),
      PRIMARY_FILE: join(root, 'repl', 'primary'),
      POD_NAME: 'db-0',
      ISC_PASSWORD: 'tok',
    });
    try {
      const { segmentRequest } = await vi.importActual<typeof import('../src/utils/replication-lag')>(
        '../src/utils/replication-lag',
      );
      // candidates 7, 12 and 99 (not journaled); next transaction 40: 41 counts, 50 is after S
      expect(await segmentRequest('127.0.0.1', port, 'tok PLAN 3 40 7,12,99')).toEqual(['7 2 0', '12 2 1', '41 3 1']);
      // the older command is unchanged
      expect(await segmentRequest('127.0.0.1', port, 'tok TXNS 3 7,12')).toEqual(['7 2', '12 2']);
    } finally {
      child.kill();
    }
  });
});
