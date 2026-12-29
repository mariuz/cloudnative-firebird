import { INIT_SQL_DIR, INIT_SQL_VOLUME, initSqlVolume } from './init-sql';
import { SEGMENT_SERVER_LIVENESS } from './lifecycle';
import { journalArchiveOf, replicaJournalOf, sameObjectStoreLocation } from './object-store-fields';
import { readFileSync } from 'fs';
import { join } from 'path';
import { V1Container, V1EnvVar, V1VolumeMount } from '@kubernetes/client-node';
import { FirebirdCluster } from '../types';
import { AGENT_PATH } from './agent';

/**
 * Journal-based asynchronous replication for Firebird 4+.
 *
 * Every instance gets the same replication.conf; its role follows from database state:
 * - the bootstrap primary creates its database offline in the init container with
 *   publication enabled, keeps an offline bootstrap seed, journals changes and archives
 *   full segments;
 * - replicas are seeded with a physical copy (init-instance.sh), preferably of a ready
 *   replica, run in read-only replica mode and apply segments from journal_source_directory.
 * Segments are shipped by two sidecars running the agent (utils/agent.ts): segment-server
 * serves the local archive (and seed copies) and segment-puller fetches new segments from
 * the current primary. The operator publishes the primary and the ready replicas (seed
 * sources) in the cluster ConfigMap. Seeds avoid locking the primary: see ISSUES.md, issue 2.
 */

/** Port of the segment server sidecar */
export const SEGMENT_PORT = 3051;

/** Mount path of the cluster ConfigMap (scripts and the current primary address) */
export const OPERATOR_CONFIG_DIR = '/etc/firebird-operator';

/** ConfigMap key holding the address of the current primary instance */
export const PRIMARY_KEY = 'primary';

/** ConfigMap key listing ready replicas that can serve seed copies, one host per line */
export const SEED_SOURCES_KEY = 'seed-sources';
/** The instance pods' IP addresses, for the isolation check when cluster DNS fails */
export const PEER_ADDRESSES_KEY = 'peer-addresses';
/** ConfigMap key listing replicas to re-seed: "<pod> <token>" per line (token: the pod UID at request time) */
export const RESEED_KEY = 'reseed';
/** ConfigMap keys with planned switchover directives: "<pod> <token>" (see init-instance.sh) */
export const PROMOTE_KEY = 'promote';
export const DEMOTE_KEY = 'demote';
/** Pod annotation requesting that a replica discards its database and is seeded again */
export const RESEED_ANNOTATION = 'firebird.cloudnative-firebird.io/reseed';

const SCRIPT_DIR = join(__dirname, '..', 'replication');

function readScript(name: string): string {
  return readFileSync(join(SCRIPT_DIR, name), 'utf8');
}

/** Replication files shipped in the cluster ConfigMap, keyed by file name */
export const REPLICATION_SCRIPTS: Readonly<Record<string, string>> = Object.fromEntries(
  ['init-instance.sh', 'init-databases.sh', 'enable-publication.sql'].map((name) => [name, readScript(name)]),
);

/** The fetch container of a physical backup's restore drill (its Job runs it inline, not from the ConfigMap) */
export const NBACKUP_CHAIN_SCRIPT = readScript('nbackup-chain.sh');

/** Scripts inlined into containers: the image check and major upgrade Jobs, the archive follower */
export const UPGRADE_SCRIPTS: Readonly<Record<string, string>> = Object.fromEntries(
  ['image-check.sh', 'major-upgrade.sh', 'archive-follower.sh'].map((name) => [name, readScript(name)]),
);

/**
 * Scripts only Jobs run (point-in-time recovery), shipped in every cluster's ConfigMap. Not part
 * of any pod template hash: changing them restarts no instance.
 */
export const JOB_SCRIPTS: Readonly<Record<string, string>> = Object.fromEntries(
  ['pitr-restore.sh'].map((name) => [name, readScript(name)]),
);

/** Returns true when journal replication is configured for the cluster */
export function replicationEnabled(cluster: FirebirdCluster): boolean {
  return Boolean(cluster.spec.replication?.enabled);
}

/** Directories used by replication, derived from spec.replication.journalDirectory */
export function replicationDirectories(cluster: FirebirdCluster, dataDir: string) {
  const base = cluster.spec.replication?.journalDirectory ?? `${dataDir}/replication`;
  return {
    base,
    journal: `${base}/journal`,
    archive: `${base}/archive`,
    source: `${base}/source`,
    state: `${base}/.last-pulled`,
  };
}

/** ConfigMap key listing the declarative databases the instances replicate, one file name per line (the agent's REPLICATED_DATABASES_FILE) */
export const REPLICATED_DATABASES_KEY = 'replicated-databases';
/** How many one cluster replicates beside its database (the agent's limit too) */
export const MAX_REPLICATED_DATABASES = 16;

/**
 * Whether the cluster may replicate declarative databases (docs/multi-database-replication.md):
 * every replicated cluster but a replica cluster, which follows the cluster database only. Until
 * v0.185.0 this needed the `firebird.cloudnative-firebird.io/replicated-databases: experimental`
 * annotation, which is no longer read.
 */
export function replicatedDatabasesAllowed(cluster: FirebirdCluster): boolean {
  return cluster.spec.replication?.enabled === true && cluster.spec.replica?.enabled !== true;
}

/**
 * Whether the instances are set up for declarative databases (the agent's list, init-databases.sh):
 * once the cluster has replicated one. status.replicatedDatabases stays (empty) after the last is
 * removed, so the replicas remove its copies; the instance pods of the other clusters do not change.
 */
export function replicatedDatabasesWired(cluster: FirebirdCluster): boolean {
  return replicatedDatabasesAllowed(cluster) && cluster.status?.replicatedDatabases !== undefined;
}

/** The declarative databases the instances replicate (status.replicatedDatabases), by file name */
export function replicatedDatabaseFiles(cluster: FirebirdCluster): string[] {
  return replicatedDatabasesWired(cluster) ? [...(cluster.status?.replicatedDatabases ?? [])].sort() : [];
}

/**
 * Why a volume snapshot of the cluster is refused: it would copy the declarative databases'
 * files without their replication state, which a cluster bootstrapped from it could not follow
 */
export function volumeSnapshotRefusal(cluster: FirebirdCluster): string | undefined {
  const files = replicatedDatabaseFiles(cluster);
  return files.length
    ? `cluster ${cluster.metadata.name} replicates declarative databases (${files.join(', ')}): a volume snapshot is refused ` +
        '(it would not cover their replication); take logical or physical backups of them (spec.database)'
    : undefined;
}

/**
 * Why the cluster may not become a replica cluster: it replicates declarative databases, which a
 * replica cluster does not follow (their copies on its replicas would be removed)
 */
export function replicaClusterRefusal(cluster: FirebirdCluster): string | undefined {
  const files = cluster.status?.replicatedDatabases ?? [];
  return cluster.spec.replica?.enabled && files.length
    ? `cluster ${cluster.metadata.name} replicates declarative databases (${files.join(', ')}): it cannot become a replica cluster, ` +
        'which follows the cluster database only (delete their FirebirdDatabases first)'
    : undefined;
}

/**
 * Why a new replica cluster may not follow this archive: a cluster of the namespace replicates
 * declarative databases into it (journals/<file>/), which a replica cluster does not follow
 */
export function replicaSourceRefusal(replica: FirebirdCluster, clusters: FirebirdCluster[]): string | undefined {
  const follows = replica.spec.replica?.enabled ? replicaJournalOf(replica) : undefined;
  if (!follows) return undefined;
  const source = clusters.find((c) => {
    const archive = journalArchiveOf(c);
    return archive && c.metadata.name !== replica.metadata.name && sameObjectStoreLocation(archive, follows) && replicatedDatabaseFiles(c).length > 0;
  });
  return source
    ? `cluster ${source.metadata.name} replicates declarative databases (${replicatedDatabaseFiles(source).join(', ')}) into the journal archive ` +
        'this replica cluster would follow: a replica cluster follows the cluster database only, refused'
    : undefined;
}

/** A declarative database's tree, under the replication directory (the agent's databases.rs) */
export function replicatedDatabaseDirectories(cluster: FirebirdCluster, dataDir: string, file: string) {
  const base = `${replicationDirectories(cluster, dataDir).base}/databases/${file}`;
  return {
    base,
    journal: `${base}/journal`,
    archive: `${base}/archive`,
    source: `${base}/source`,
    state: `${base}/.last-pulled`,
  };
}

/** Hours unapplied segments are kept at most (maxSegmentRetentionHours, never below segmentRetentionHours) */
export function maxSegmentRetentionHours(cluster: FirebirdCluster): number {
  const replication = cluster.spec.replication;
  return Math.max(replication?.maxSegmentRetentionHours ?? 168, replication?.segmentRetentionHours ?? 24);
}

/** Stable DNS name of an instance through the headless Service */
export function instanceHost(cluster: FirebirdCluster, podName: string): string {
  return `${podName}.${cluster.metadata.name}-headless`;
}

/**
 * Builds replication.conf. The same file is used on every instance: primary settings
 * (journal and archive) only take effect while publication is enabled, and replica settings
 * (journal_source_directory) only while the database is in replica mode.
 */
export function buildReplicationConf(cluster: FirebirdCluster, databasePath: string, dataDir: string): string {
  const archiveTimeout = cluster.spec.replication?.archiveTimeoutSeconds ?? 10;
  // one section per database, each with its own journal, archive and source (a declarative
  // database's in its tree)
  const section = (path: string, dirs: { base: string; journal: string; archive: string; source: string }) => [
    `database = ${path}`,
    '{',
    `    journal_directory = ${dirs.journal}`,
    `    journal_archive_directory = ${dirs.archive}`,
    // copied under a temporary name and renamed once complete (one rename, same directory), so the
    // archive never holds a segment being copied; the agent prunes a copy left unfinished
    '    journal_archive_command = "test ! -f $(archivepathname) && cp $(pathname) $(archivepathname).tmp && mv $(archivepathname).tmp $(archivepathname)"',
    `    journal_archive_timeout = ${archiveTimeout}`,
    `    journal_source_directory = ${dirs.source}`,
    '    apply_idle_timeout = 5',
    // synchronous replication (replication.mode sync): the primary's sync_replica entry, written by
    // its segment server and read when the database is opened; strict, so a commit fails rather
    // than leave the standby behind
    ...(cluster.spec.replication?.mode === 'sync' ? ['    report_errors = true', '    disable_on_error = false'] : []),
    `    include ${dirs.base}/sync.conf`,
    '}',
    '',
  ];
  return [
    'database',
    '{',
    '}',
    '',
    ...section(databasePath, replicationDirectories(cluster, dataDir)),
    ...replicatedDatabaseFiles(cluster).flatMap((file) =>
      section(`${dataDir}/${file}`, replicatedDatabaseDirectories(cluster, dataDir, file)),
    ),
  ].join('\n');
}

/** Environment shared by the replication init container and sidecars */
function replicationEnv(
  cluster: FirebirdCluster,
  databasePath: string,
  dataDir: string,
  credentials: V1EnvVar[],
): V1EnvVar[] {
  const dirs = replicationDirectories(cluster, dataDir);
  return [
    ...credentials,
    { name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } },
    { name: 'DATA_DIR', value: dataDir },
    { name: 'REPLICATION_DIR', value: dirs.base },
    { name: 'DATABASE_PATH', value: databasePath },
    { name: 'JOURNAL_DIR', value: dirs.journal },
    { name: 'ARCHIVE_DIR', value: dirs.archive },
    { name: 'SOURCE_DIR', value: dirs.source },
    { name: 'STATE_FILE', value: dirs.state },
    { name: 'PRIMARY_FILE', value: `${OPERATOR_CONFIG_DIR}/${PRIMARY_KEY}` },
    { name: 'SEED_SOURCES_FILE', value: `${OPERATOR_CONFIG_DIR}/${SEED_SOURCES_KEY}` },
    { name: 'PEER_ADDRESSES_FILE', value: `${OPERATOR_CONFIG_DIR}/${PEER_ADDRESSES_KEY}` },
    { name: 'RESEED_FILE', value: `${OPERATOR_CONFIG_DIR}/${RESEED_KEY}` },
    { name: 'PROMOTE_FILE', value: `${OPERATOR_CONFIG_DIR}/${PROMOTE_KEY}` },
    { name: 'DEMOTE_FILE', value: `${OPERATOR_CONFIG_DIR}/${DEMOTE_KEY}` },
    { name: 'ALLOW_LIVE_SEED', value: String(cluster.spec.replication?.allowLiveSeedFromPrimary !== false) },
    { name: 'SCRIPT_DIR', value: OPERATOR_CONFIG_DIR },
    { name: 'SEGMENT_PORT', value: String(SEGMENT_PORT) },
    {
      name: 'SEGMENT_RETENTION_SECONDS',
      value: String((cluster.spec.replication?.segmentRetentionHours ?? 24) * 3600),
    },
    {
      name: 'SEGMENT_MAX_RETENTION_SECONDS',
      value: String(maxSegmentRetentionHours(cluster) * 3600),
    },
    // only when enabled, so the instance pods of other clusters do not change
    ...(cluster.spec.replication?.pruneAppliedSegments
      ? [
          { name: 'PRUNE_APPLIED', value: 'true' },
          ...(journalArchiveOf(cluster) ? [{ name: 'ARCHIVE_UPLOAD', value: 'true' }] : []),
        ]
      : []),
    // recovery points within a segment, for point-in-time recovery from the journal archive
    ...(journalArchiveOf(cluster) ? [{ name: 'RECOVERY_POINTS', value: 'true' }] : []),
    ...isolationCheckEnv(cluster),
    // only once the cluster replicates declarative databases, so the instance pods of other clusters do not change
    ...(replicatedDatabasesWired(cluster)
      ? [{ name: 'REPLICATED_DATABASES_FILE', value: `${OPERATOR_CONFIG_DIR}/${REPLICATED_DATABASES_KEY}` }]
      : []),
  ];
}

/**
 * Primary isolation check (`fb-agent isolation-check`, started by the segment server), with automatic
 * failover only: only then can a replica be promoted while the primary is cut off.
 */
export function isolationCheckTimeoutSeconds(cluster: FirebirdCluster): number | undefined {
  const failover = cluster.spec.replication?.failover;
  if (!failover?.enabled || failover.isolationCheck?.enabled === false) return undefined;
  return failover.isolationCheck?.timeoutSeconds ?? DEFAULT_ISOLATION_TIMEOUT_SECONDS;
}

export const DEFAULT_ISOLATION_TIMEOUT_SECONDS = 20;

/**
 * The isolation check's fence of a primary nothing reaches (fenceWhenUnreached): how long neither
 * the operator nor a replica may have reached it, or undefined when off
 */
export function contactTimeoutSeconds(cluster: FirebirdCluster): number | undefined {
  const check = cluster.spec.replication?.failover?.isolationCheck;
  if (isolationCheckTimeoutSeconds(cluster) === undefined || check?.fenceWhenUnreached === false) return undefined;
  return check?.contactTimeoutSeconds ?? DEFAULT_CONTACT_TIMEOUT_SECONDS;
}

export const DEFAULT_CONTACT_TIMEOUT_SECONDS = 60;

function isolationCheckEnv(cluster: FirebirdCluster): V1EnvVar[] {
  const timeout = isolationCheckTimeoutSeconds(cluster);
  // only when enabled, so the instance pods of other clusters do not change
  if (timeout === undefined) return [];
  return [
    { name: 'ISOLATION_TIMEOUT_SECONDS', value: String(timeout) },
    { name: 'POD_IP', valueFrom: { fieldRef: { fieldPath: 'status.podIP' } } },
    { name: 'PEERS_SERVICE', value: `${cluster.metadata.name}-headless` },
    ...(contactTimeoutSeconds(cluster) !== undefined
      ? [{ name: 'CONTACT_TIMEOUT_SECONDS', value: String(contactTimeoutSeconds(cluster)) }]
      : []),
  ];
}

/**
 * Builds the replication init container, sidecars and mounts for the instance pod.
 * The data volume and cluster ConfigMap volume are provided by the StatefulSet.
 */
export function buildReplicationContainers(
  cluster: FirebirdCluster,
  options: { image: string; databasePath: string; dataDir: string; credentials: V1EnvVar[] },
): { initContainer: V1Container; sidecars: V1Container[]; mainMounts: V1VolumeMount[] } {
  const env = replicationEnv(cluster, options.databasePath, options.dataDir, options.credentials);
  const mounts: V1VolumeMount[] = [
    { name: 'firebird-data', mountPath: options.dataDir },
    { name: 'cluster-config', mountPath: OPERATOR_CONFIG_DIR, readOnly: true },
  ];
  const confMount: V1VolumeMount = {
    name: 'cluster-config',
    mountPath: '/opt/firebird/replication.conf',
    subPath: 'replication.conf',
  };

  return {
    initContainer: {
      name: 'replication-init',
      image: options.image,
      // the declarative databases after the cluster database's (init-databases.sh), once there are any
      command: replicatedDatabasesWired(cluster)
        ? ['sh', '-c', `sh ${OPERATOR_CONFIG_DIR}/init-instance.sh && sh ${OPERATOR_CONFIG_DIR}/init-databases.sh`]
        : ['sh', `${OPERATOR_CONFIG_DIR}/init-instance.sh`],
      // bootstrap.initSql and initSqlRefs, run when it creates the database (utils/init-sql.ts)
      env: initSqlVolume(cluster) ? [...env, { name: 'INIT_SQL_DIR', value: INIT_SQL_DIR }] : env,
      volumeMounts: [
        ...mounts,
        confMount,
        ...(initSqlVolume(cluster) ? [{ name: INIT_SQL_VOLUME, mountPath: INIT_SQL_DIR, readOnly: true }] : []),
      ],
    },
    sidecars: [
      {
        name: 'segment-server',
        image: options.image,
        command: [AGENT_PATH, 'segment-server'],
        ports: [{ name: 'segments', containerPort: SEGMENT_PORT, protocol: 'TCP' }],
        livenessProbe: SEGMENT_SERVER_LIVENESS,
        env,
        volumeMounts: [...mounts, confMount],
      },
      {
        name: 'segment-puller',
        image: options.image,
        command: [AGENT_PATH, 'puller'],
        env,
        volumeMounts: mounts,
      },
    ],
    // the database is created by the init container, so the entrypoint never runs initdb scripts
    mainMounts: [confMount],
  };
}
