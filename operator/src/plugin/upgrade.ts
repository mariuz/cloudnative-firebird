import { createHash } from 'crypto';
import { V1Job, V1Pod } from '@kubernetes/client-node';
import { API_GROUP, FirebirdCluster, FirebirdDatabase, FirebirdScheduledBackup } from '../types';
import { clusterPodSettings, withInheritedMetadata, withPullPolicy } from '../utils/pod-settings';
import type { PluginApi, PluginIo } from './cli';

/**
 * kubectl firebird upgrade: a dry run of a Firebird version change before spec.imageName (or the
 * image catalog's major version) moves, and `--apply` to make the change. The operator's own path
 * is unchanged (utils/major-upgrade.ts): it checks the image again and, for a newer on-disk
 * structure, stops every instance and converts each volume with gbak. The dry run says beforehand
 * what that will do: the images' versions and ODS (an image check Job of its own, the same script
 * as the operator's), which databases are converted and which discarded, the free space each
 * volume needs for it, how long the cluster is offline (from the database size), and what would
 * hold or stop it. Like the rest of the plugin it does not load the operator's modules that read
 * the replication scripts: the script and paths it repeats are checked by the tests.
 */

export const DATA_DIR = '/var/lib/firebird/data';
/** utils/resources.ts SECURITY_DB_PATH */
export const SECURITY_DB = `${DATA_DIR}/system/security.fdb`;
/** Where the conversion keeps its backups and the old files (major-upgrade.sh W) */
export const UPGRADE_WORK_DIR = `${DATA_DIR}/.major-upgrade`;
/** The conversion speed assumed without a restore drill to go by (gbak backup, then restore) */
export const DEFAULT_RATE_MIB = 20;
/** The user and group the check Job runs as (utils/resources.ts FIREBIRD_UID) */
export const UPGRADE_CHECK_UID = 84;
/** Container names of the check Job: the image the instances run, and the new one */
export const UPGRADE_CHECK_CONTAINERS = { from: 'current', to: 'new' } as const;

/** src/replication/image-check.sh, as the operator's image check Job runs it */
export const IMAGE_CHECK_SCRIPT = `#!/bin/sh
# Image check (utils/major-upgrade.ts): the server version of this image and the on-disk structure
# (ODS) of a database it creates, written to the termination message as "ODS <major.minor>
# VERSION <version>". Runs embedded, in a scratch directory.
set -eu
t=$(mktemp -d)
echo "CREATE DATABASE '$t/check.fdb'; COMMIT;" | isql -q
ods=$(gstat -h "$t/check.fdb" | sed -n 's/^[[:space:]]*ODS version[[:space:]]*\\([0-9][0-9.]*\\).*/\\1/p')
version=$(isql -z < /dev/null 2>&1 | sed -n 's/^ISQL Version: [A-Z0-9]*-[A-Z]\\([0-9][0-9.]*\\).*/\\1/p' | head -n 1)
rm -rf "$t"
[ -n "$ods" ] || { echo "cannot read the ODS of a new database" >&2; exit 1; }
result="ODS $ods VERSION \${version:-unknown}"
echo "$result"
{ printf '%s' "$result" > /dev/termination-log; } 2>/dev/null || true
`;

/**
 * Run in each instance's firebird container: the volume's size and free bytes, the size of each
 * file named that exists and of every database file directly in the data directory, and what an earlier upgrade left in the work directory.
 * Arguments: the data directory, the work directory, then the files.
 */
export const VOLUME_SCRIPT = [
  'set -u',
  'df -Pk "$1" | awk \'NR == 2 { printf "volume %.0f %.0f\\n", $2 * 1024, $4 * 1024 }\'',
  'data="$1"',
  'work="$2"',
  'shift 2',
  'for f in "$@"; do if [ -f "$f" ]; then echo "file $(stat -c %s "$f") $f"; fi; done',
  // every database file in the data directory, as major-upgrade.sh lists them
  'for f in "$data"/*.fdb; do if [ -f "$f" ]; then echo "file $(stat -c %s "$f") $f"; fi; done',
  'if [ -d "$work" ]; then du -sk "$work" | awk \'{ printf "leftover %.0f\\n", $1 * 1024 }\'; fi',
].join('\n');

/** What an image check reports about an image */
export interface ImageFacts {
  ods: string;
  version: string;
}

/** Parses an image check termination message ("ODS 13.1 VERSION 5.0.4.1812") */
export function parseImageFacts(message: string | undefined): ImageFacts | undefined {
  const match = /^ODS (\d+\.\d+) VERSION (\S+)$/.exec((message ?? '').trim());
  return match ? { ods: match[1], version: match[2] } : undefined;
}

const odsMajor = (ods: string) => Number(ods.split('.')[0]);

export type ChangeKind = 'Compatible' | 'Upgrade' | 'Refused';

/** What a change from one image to another means for the databases (utils/major-upgrade.ts imageChangeKind) */
export function changeKind(from: ImageFacts, to: ImageFacts): ChangeKind {
  const delta = odsMajor(to.ods) - odsMajor(from.ods);
  return delta === 0 ? 'Compatible' : delta > 0 ? 'Upgrade' : 'Refused';
}

/** Name of the dry run's image check Job (one per pair of images) */
export function upgradeCheckJobName(cluster: FirebirdCluster, from: string, to: string): string {
  const hash = createHash('sha256').update(`${from}>${to}`).digest('hex').slice(0, 8);
  return `${cluster.metadata.name.slice(0, 40)}-upgrade-check-${hash}`;
}

/** The dry run's image check: both images run the image check script, each in its own container */
export function buildUpgradeCheckJob(cluster: FirebirdCluster, from: string, to: string): V1Job {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = {
    'app.kubernetes.io/name': 'firebird',
    'app.kubernetes.io/component': 'upgrade-check',
    'app.kubernetes.io/managed-by': 'kubectl-firebird',
    [`${API_GROUP}/cluster`]: name,
  };
  const container = (containerName: string, image: string) =>
    withPullPolicy(cluster, {
      name: containerName,
      image,
      command: ['/bin/sh', '-c', IMAGE_CHECK_SCRIPT],
      // embedded: the user name only
      env: [{ name: 'ISC_USER', value: 'SYSDBA' }],
      resources: { requests: { cpu: '10m', memory: '64Mi' } },
      securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ['ALL'] } },
    });
  return withInheritedMetadata(cluster, {
    apiVersion: 'batch/v1',
    kind: 'Job',
    metadata: { name: upgradeCheckJobName(cluster, from, to), namespace, labels },
    spec: {
      backoffLimit: 0,
      // deleted by the dry run once read; otherwise after an hour
      ttlSecondsAfterFinished: 3600,
      template: {
        metadata: { labels },
        spec: {
          restartPolicy: 'Never',
          ...clusterPodSettings(cluster),
          securityContext: {
            runAsNonRoot: true,
            runAsUser: UPGRADE_CHECK_UID,
            runAsGroup: UPGRADE_CHECK_UID,
            seccompProfile: { type: 'RuntimeDefault' },
          },
          containers: [container(UPGRADE_CHECK_CONTAINERS.from, from), container(UPGRADE_CHECK_CONTAINERS.to, to)],
          ...(cluster.spec.nodeSelector ? { nodeSelector: cluster.spec.nodeSelector } : {}),
          ...(cluster.spec.tolerations ? { tolerations: cluster.spec.tolerations } : {}),
        },
      },
    },
  });
}

/** Waiting reasons of a container that will not start by itself */
const STUCK = new Set(['ErrImagePull', 'ImagePullBackOff', 'InvalidImageName', 'CreateContainerConfigError', 'CreateContainerError']);

/** The outcome of the check Job's pods: both images' facts, why it failed, or undefined while it runs */
export function checkOutcome(pods: V1Pod[], from: string, to: string): { from: ImageFacts; to: ImageFacts } | { error: string } | undefined {
  const images: Record<string, string> = { [UPGRADE_CHECK_CONTAINERS.from]: from, [UPGRADE_CHECK_CONTAINERS.to]: to };
  for (const pod of pods) {
    const statuses = pod.status?.containerStatuses ?? [];
    for (const s of statuses) {
      const waiting = s.state?.waiting;
      if (waiting?.reason && STUCK.has(waiting.reason)) {
        return { error: `${images[s.name] ?? s.name}: ${waiting.reason}${waiting.message ? ` (${waiting.message})` : ''}` };
      }
    }
    const done = statuses.length === 2 && statuses.every((s) => s.state?.terminated);
    if (!done && pod.status?.phase !== 'Failed') continue;
    const facts: Record<string, ImageFacts | undefined> = {};
    const errors: string[] = [];
    for (const s of statuses) {
      const terminated = s.state?.terminated;
      facts[s.name] = parseImageFacts(terminated?.message);
      if (!facts[s.name]) {
        errors.push(`${images[s.name] ?? s.name}: ${terminated ? `exit code ${terminated.exitCode}${terminated.reason ? ` (${terminated.reason})` : ''}` : 'did not run'}`);
      }
    }
    const fromFacts = facts[UPGRADE_CHECK_CONTAINERS.from];
    const toFacts = facts[UPGRADE_CHECK_CONTAINERS.to];
    if (fromFacts && toFacts) return { from: fromFacts, to: toFacts };
    return { error: errors.join('; ') || 'no result' };
  }
  return undefined;
}

/** What one instance volume holds, as VOLUME_SCRIPT reports it */
export interface VolumeFacts {
  pod: string;
  /** The volume could not be measured (the instance is not running, exec refused) */
  error?: string;
  size?: number;
  free?: number;
  /** Bytes of each file found, by path */
  files: Record<string, number>;
  /** Bytes an earlier upgrade left in the work directory */
  leftover?: number;
}

export function parseVolumeFacts(pod: string, output: string): VolumeFacts {
  const facts: VolumeFacts = { pod, files: {} };
  for (const line of output.split('\n')) {
    const [kind, ...rest] = line.trim().split(' ');
    if (kind === 'volume' && rest.length === 2) {
      facts.size = Number(rest[0]);
      facts.free = Number(rest[1]);
    } else if (kind === 'file' && rest.length >= 2 && /^\d+$/.test(rest[0])) {
      facts.files[rest.slice(1).join(' ')] = Number(rest[0]);
    } else if (kind === 'leftover' && rest.length === 1) {
      facts.leftover = Number(rest[0]);
    }
  }
  if (facts.free === undefined) facts.error = 'no free space reported';
  return facts;
}

const fileOf = (path: string) => path.slice(path.lastIndexOf('/') + 1);

/** A file directly in the data directory named *.fdb: the files major-upgrade.sh converts besides the security database */
export function isDataFile(path: string): boolean {
  return path.startsWith(`${DATA_DIR}/`) && !path.slice(DATA_DIR.length + 1).includes('/') && path.endsWith('.fdb');
}

/** The files of a cluster's declarative databases (FirebirdDatabase), by resource name */
export function declarativeDatabases(databases: FirebirdDatabase[], cluster: string): { name: string; path: string }[] {
  return databases
    .filter((d) => d.spec.clusterName === cluster && d.status?.phase !== 'Dropping')
    .map((d) => ({ name: d.metadata.name, path: d.status?.path ?? `${DATA_DIR}/${d.spec.databaseName ?? `${d.metadata.name}.fdb`}` }));
}

/**
 * The conversion speed in bytes per second, and where it comes from: --rate, else the newest
 * successful restore drill of the cluster's logical backups (a gbak restore as the conversion's; a
 * physical chain is only copied: restored bytes over the drill's restore and
 * validation), else DEFAULT_RATE_MIB
 */
export function conversionRate(scheduled: FirebirdScheduledBackup[], cluster: string, rateMiB?: number): { bytesPerSecond: number; source: string } {
  if (rateMiB !== undefined) return { bytesPerSecond: rateMiB * 1048576, source: `--rate ${rateMiB} MiB/s` };
  const drills = scheduled
    .filter((s) => s.spec.clusterName === cluster && (s.spec.type ?? 'logical') === 'logical')
    .map((s) => ({ schedule: s.metadata.name, result: s.status?.restoreDrill?.lastResult }))
    .filter((d) => d.result?.outcome === 'Succeeded' && (d.result.restoredBytes ?? 0) > 0 && (d.result.durationSeconds ?? 0) > 0)
    .sort((a, b) => new Date(b.result!.time).getTime() - new Date(a.result!.time).getTime());
  const drill = drills[0];
  if (drill) {
    const bytesPerSecond = drill.result!.restoredBytes! / drill.result!.durationSeconds!;
    return { bytesPerSecond, source: `the restore drill of ${drill.schedule} (${formatBytes(bytesPerSecond)}/s)` };
  }
  return { bytesPerSecond: DEFAULT_RATE_MIB * 1048576, source: `${DEFAULT_RATE_MIB} MiB/s assumed: --rate sets another, a restore drill measures it` };
}

export function formatBytes(bytes: number): string {
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let value = bytes;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  return unit === 0 ? `${Math.round(value)} B` : `${value.toFixed(1)} ${units[unit]}`;
}

export function formatDuration(seconds: number): string {
  const s = Math.max(1, Math.ceil(seconds));
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m${s % 60 ? ` ${s % 60}s` : ''}`;
  const m = Math.round(s / 60);
  return `${Math.floor(m / 60)}h${m % 60 ? ` ${m % 60}m` : ''}`;
}

/** Seconds the instances take to stop, and to start on the new image, besides the conversion */
export const STOP_START_SECONDS = 120;

export interface UpgradePlanInput {
  cluster: FirebirdCluster;
  from: string;
  to: string;
  /** The spec change, as a sentence ("spec.imageName: a -> b") */
  change: string;
  /** The image check's result, or why there is none */
  check: { from: ImageFacts; to: ImageFacts } | { error: string };
  /** The primary, with replication */
  primary?: string;
  /** Every instance, measured or not */
  volumes: VolumeFacts[];
  databases: FirebirdDatabase[];
  rate: { bytesPerSecond: number; source: string };
  /** reconciliationPaused(cluster) */
  paused?: string;
}

export interface UpgradePlan {
  kind?: ChangeKind;
  lines: string[];
  /** What stops --apply */
  blockers: string[];
  /** What --apply does not stop, but the user should know */
  warnings: string[];
}

/** The dry run's report: what the change does, what it needs, and what holds or stops it */
export function upgradePlan(input: UpgradePlanInput): UpgradePlan {
  const { cluster, from, to, check, primary, volumes, rate } = input;
  const name = cluster.metadata.name;
  const replication = cluster.spec.replication?.enabled === true;
  const lines: string[] = [];
  const blockers: string[] = [];
  const warnings: string[] = [];
  const field = (label: string, value: string) => lines.push(`${`${label}:`.padEnd(13)}${value}`);

  field('Cluster', `${cluster.metadata.namespace ?? 'default'}/${name}`);
  field('Change', input.change);
  if (input.paused) warnings.push(`${input.paused}: the operator makes no change until it is resumed`);
  const upgrade = cluster.status?.majorUpgrade;
  if (upgrade && upgrade.phase !== 'Completed') {
    blockers.push(`a major upgrade from ${upgrade.from} to ${upgrade.to} is ${upgrade.phase}: let it finish (or abandon it) first`);
  }

  if ('error' in check) {
    field('Check', `failed: ${check.error}`);
    blockers.push(`the image check failed (${check.error}): the operator would keep the instances on ${from}`);
    return { lines, blockers, warnings };
  }
  const kind = changeKind(check.from, check.to);
  field('From', `${from} (Firebird ${check.from.version}, ODS ${check.from.ods})`);
  field('To', `${to} (Firebird ${check.to.version}, ODS ${check.to.ods})`);
  if (kind === 'Refused') {
    field('Outcome', 'refused: a newer on-disk structure cannot be moved back');
    blockers.push(`${to} cannot open the databases of ${from}: restore a logical backup into a new cluster instead`);
    return { kind, lines, blockers, warnings };
  }
  if (kind === 'Compatible') {
    field('Outcome', 'same on-disk structure: a rolling update (replicas first, then a switchover or restart of the primary); nothing is converted');
    return { kind, lines, blockers, warnings };
  }

  field('Outcome', `major upgrade: every instance stops, a Job per volume converts it with gbak, the instances start on ${to}`);
  const switchover = cluster.status?.switchover;
  if (switchover && switchover.phase !== 'Completed' && switchover.phase !== 'Failed') {
    warnings.push(`a ${switchover.kind ?? 'switchover'} is in progress: the upgrade waits for it`);
  }
  if (primary && (cluster.status?.fencedInstances ?? []).includes(primary)) {
    warnings.push(`the primary ${primary} is fenced: the upgrade waits until it is unfenced`);
  }

  const databasePath = `${DATA_DIR}/${cluster.spec.databaseName ?? 'mydb.fdb'}`;
  // the replicated declarative databases (by file): a replica discards its copies, as its database
  const replicatedFiles = new Set(
    replication ? [...(cluster.status?.replicatedDatabases ?? []), ...declarativeDatabases(input.databases, name).map((d) => fileOf(d.path))] : [],
  );
  const label = (path: string) => (path === databasePath ? 'database' : path === SECURITY_DB ? 'security' : fileOf(path));
  // the cluster database first, the security database last
  const order = (path: string) => (path === databasePath ? 0 : path === SECURITY_DB ? 2 : 1);
  const rows = [['INSTANCE', 'ROLE', 'CONVERTS', 'NEEDS', 'FREE', '']];
  let longest = 0;
  let seedBytes: number | undefined;
  for (const volume of volumes) {
    const role = !replication ? 'standalone' : volume.pod === primary ? 'primary' : 'replica';
    if (volume.error) {
      rows.push([volume.pod, role, role === 'replica' ? 'security, other files' : 'database, security, other files', '?', '?', `not measured: ${volume.error}`]);
      warnings.push(`${volume.pod} could not be measured (${volume.error}): check its free space by hand`);
      continue;
    }
    // what major-upgrade.sh converts: the security database and every database file in the data
    // directory, but on a replica its database and its copies of the replicated ones (discarded)
    const files = Object.entries(volume.files)
      .filter(([path, size]) => path === SECURITY_DB || (isDataFile(path) && size >= 1024))
      .sort(([a], [b]) => order(a) - order(b) || a.localeCompare(b));
    const discarded = (path: string) => role === 'replica' && (path === databasePath || replicatedFiles.has(fileOf(path)));
    const converted = files.filter(([path]) => !discarded(path));
    const bytes = converted.reduce((sum, [, size]) => sum + size, 0);
    if (role === 'primary') {
      seedBytes = files.filter(([path]) => path === databasePath || replicatedFiles.has(fileOf(path))).reduce((sum, [, size]) => sum + size, 0);
    }
    // the gbak backup and the new file, besides the old file (kept): a backup is at most the database's size
    const needs = 2 * bytes;
    const enough = (volume.free ?? 0) >= needs;
    rows.push([
      volume.pod,
      role,
      converted.map(([path, size]) => `${label(path)} ${formatBytes(size)}`).join(', '),
      formatBytes(needs),
      formatBytes(volume.free ?? 0),
      enough ? 'ok' : 'NOT ENOUGH',
    ]);
    if (!enough) {
      blockers.push(
        `${volume.pod} has ${formatBytes(volume.free ?? 0)} free, the conversion needs ${formatBytes(needs)} (a backup and a new file of ${formatBytes(bytes)}): ` +
          `grow spec.storage.size first`,
      );
    }
    if (volume.leftover) {
      warnings.push(`${volume.pod} keeps ${formatBytes(volume.leftover)} in ${UPGRADE_WORK_DIR} from an earlier upgrade: delete what is verified to free it`);
    }
    longest = Math.max(longest, (2 * bytes) / rate.bytesPerSecond);
  }
  lines.push('', 'Volumes (the old files stay in .major-upgrade until deleted):', table(rows), '');
  field('Offline', `about ${formatDuration(STOP_START_SECONDS + longest)}: the conversion at ${rate.source}, plus the instances stopping and starting`);
  if (replication) {
    const replicas = volumes.filter((v) => v.pod !== primary).map((v) => v.pod);
    field(
      'Replication',
      `${primary ?? `${name}-0`}'s database${replicatedFiles.size ? ` and the replicated ${[...replicatedFiles].sort().join(', ')} are` : ' is'} converted` +
        (replicas.length
          ? `; ${replicas.join(', ')} ${replicas.length === 1 ? 'discards its copies and is' : 'discard their copies and are'} seeded again from it` +
            `${seedBytes !== undefined ? ` (${formatBytes(seedBytes)} each)` : ''} once the primary runs ${to}`
          : ''),
    );
  }
  field('Afterwards', 'take a new base backup: archived journal segments and physical backups from before the upgrade cannot be replayed onto the new on-disk structure');
  return { kind, lines, blockers, warnings };
}

function table(rows: string[][]): string {
  const widths = rows[0].map((_, c) => Math.max(...rows.map((r) => (r[c] ?? '').length)));
  return rows.map((r) => r.map((cell, c) => (c === r.length - 1 ? cell : cell.padEnd(widths[c]))).join('  ').trimEnd()).join('\n');
}

/** Runs the dry run's image check Job, unless the operator already decided this pair; the Job is deleted once read */
export async function checkImages(
  api: PluginApi,
  io: PluginIo,
  cluster: FirebirdCluster,
  from: string,
  to: string,
  timeoutSeconds: number,
): Promise<{ from: ImageFacts; to: ImageFacts } | { error: string }> {
  const decided = cluster.status?.imageCheck;
  if (decided && decided.from === from && decided.to === to && decided.fromOds && decided.toOds) {
    return { from: { ods: decided.fromOds, version: decided.fromVersion ?? '?' }, to: { ods: decided.toOds, version: decided.toVersion ?? '?' } };
  }
  const namespace = cluster.metadata.namespace ?? 'default';
  const job = buildUpgradeCheckJob(cluster, from, to);
  const jobName = job.metadata!.name!;
  try {
    await api.createJob(namespace, job);
  } catch (err) {
    // the Job of an earlier dry run of the same images: read it
    if ((err as { code?: number; statusCode?: number }).code !== 409 && (err as { statusCode?: number }).statusCode !== 409) throw err;
  }
  io.err(`checking ${from} and ${to} (Job ${jobName})...`);
  const deadline = io.now().getTime() + timeoutSeconds * 1000;
  for (;;) {
    const outcome = checkOutcome(await api.listPods(namespace, `job-name=${jobName}`), from, to);
    if (outcome) {
      if ('error' in outcome) return { error: `${outcome.error} (Job ${jobName} kept: kubectl describe job ${jobName} -n ${namespace})` };
      await api.deleteJob(namespace, jobName).catch(() => undefined);
      return outcome;
    }
    if (io.now().getTime() >= deadline) {
      return { error: `no result in ${timeoutSeconds}s (Job ${jobName} kept: kubectl describe job ${jobName} -n ${namespace}; --timeout waits longer)` };
    }
    await io.sleep(3000);
  }
}

/** Measures every instance volume with VOLUME_SCRIPT in its firebird container */
export async function measureVolumes(
  io: PluginIo,
  cluster: FirebirdCluster,
  pods: V1Pod[],
  files: string[],
  context: string | undefined,
): Promise<VolumeFacts[]> {
  const namespace = cluster.metadata.namespace ?? 'default';
  const byName = new Map(pods.map((p) => [p.metadata?.name ?? '', p]));
  const result: VolumeFacts[] = [];
  for (let i = 0; i < cluster.spec.instances; i++) {
    const pod = `${cluster.metadata.name}-${i}`;
    const found = byName.get(pod);
    if (!found || found.status?.phase !== 'Running' || found.metadata?.deletionTimestamp) {
      result.push({ pod, files: {}, error: found ? `the instance is ${found.metadata?.deletionTimestamp ? 'terminating' : found.status?.phase ?? 'not running'}` : 'the instance is not running' });
      continue;
    }
    const args = [
      ...(context ? ['--context', context] : []),
      '-n', namespace, 'exec', pod, '-c', 'firebird', '--',
      'sh', '-c', VOLUME_SCRIPT, 'sh', DATA_DIR, UPGRADE_WORK_DIR, ...files,
    ];
    const { code, stdout, stderr } = await io.capture(args);
    if (code !== 0) {
      result.push({ pod, files: {}, error: (stderr.trim().split('\n').pop() || `kubectl exec exited with ${code}`).slice(0, 200) });
      continue;
    }
    result.push(parseVolumeFacts(pod, stdout));
  }
  return result;
}
