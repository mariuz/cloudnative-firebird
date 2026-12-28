import { CoreV1Event, dumpYaml, V1Deployment, V1Job, V1PersistentVolumeClaim, V1Pod, V1Service, V1StatefulSet } from '@kubernetes/client-node';
import {
  API_GROUP,
  API_VERSION,
  RECONCILIATION_DISABLED_ANNOTATION,
  FirebirdBackup,
  FirebirdCluster,
  FirebirdDatabase,
  FirebirdImageCatalog,
  FirebirdRestore,
  FirebirdScheduledBackup,
} from '../types';
import { isPodReady, ROLE_LABEL } from '../utils/routing';
import { nextCronTime } from '../utils/cron';
import { formatEvents, listYaml, operatorLogLines, podContainers, sanitize } from './report';
import { BENCH_TABLE, buildBenchJob } from './bench';
import { RECONCILIATION_LOOP_ANNOTATION, reconciliationPaused } from '../utils/suspension';
import { checkImages, conversionRate, measureVolumes, SECURITY_DB, upgradePlan } from './upgrade';

/**
 * kubectl-firebird, the kubectl plugin (CloudNativePG's kubectl cnpg): status of a cluster and the
 * day-2 actions the operator exposes through annotations and fields, without writing them by hand.
 * The plugin only edits the resources; the operator does the work. Its imports stay light (types
 * and routing): the operator's constants it writes are repeated here and checked by the tests.
 */

export const PLUGIN_VERSION = '0.205.0';

export const TARGET_PRIMARY_ANNOTATION = `${API_GROUP}/targetPrimary`;
export const FENCED_INSTANCES_ANNOTATION = `${API_GROUP}/fencedInstances`;
export const RESEED_ANNOTATION = `${API_GROUP}/reseed`;
export const RESTARTED_AT_ANNOTATION = 'kubectl.kubernetes.io/restartedAt';
/** The reseed annotation's value that re-creates the instance's volume (utils/volume-recreation.ts) */
export const RESEED_VOLUME = 'volume';
/** Where the operator runs by default (config/deploy), and its pods' label */
export const OPERATOR_NAMESPACE = 'cloudnative-firebird-system';
export const OPERATOR_SELECTOR = 'app.kubernetes.io/name=cloudnative-firebird';
const CLUSTER_LABEL = `${API_GROUP}/cluster`;

/** The Kubernetes calls the plugin makes */
export interface PluginApi {
  getCluster(namespace: string, name: string): Promise<FirebirdCluster>;
  /** JSON merge patch (null removes a field) */
  patchCluster(namespace: string, name: string, patch: object): Promise<void>;
  listPods(namespace: string, labelSelector: string): Promise<V1Pod[]>;
  patchPod(namespace: string, name: string, patch: object): Promise<void>;
  deletePod(namespace: string, name: string): Promise<void>;
  patchStatefulSet(namespace: string, name: string, patch: object): Promise<void>;
  listBackups(namespace: string): Promise<FirebirdBackup[]>;
  listScheduledBackups(namespace: string): Promise<FirebirdScheduledBackup[]>;
  /** JSON merge patch of a FirebirdScheduledBackup */
  patchScheduledBackup(namespace: string, name: string, patch: object): Promise<void>;
  listDatabases(namespace: string): Promise<FirebirdDatabase[]>;
  createBackup(namespace: string, body: FirebirdBackup): Promise<void>;
  createRestore(namespace: string, body: FirebirdRestore): Promise<void>;
  createJob(namespace: string, body: V1Job): Promise<void>;
  /** upgrade: the dry run's image check Job, once read */
  deleteJob(namespace: string, name: string): Promise<void>;
  /** upgrade: a FirebirdImageCatalog (namespaced) or FirebirdClusterImageCatalog */
  getImageCatalog(kind: string, namespace: string, name: string): Promise<FirebirdImageCatalog>;
  /** version: the operator's Deployments */
  listDeployments(namespace: string, labelSelector: string): Promise<V1Deployment[]>;
  /** report: the Kubernetes server's version (gitVersion) */
  serverVersion(): Promise<string>;
  /** report */
  getStatefulSet(namespace: string, name: string): Promise<V1StatefulSet>;
  listServices(namespace: string, labelSelector: string): Promise<V1Service[]>;
  listClaims(namespace: string, labelSelector: string): Promise<V1PersistentVolumeClaim[]>;
  listEvents(namespace: string): Promise<CoreV1Event[]>;
  readPodLog(namespace: string, pod: string, container: string): Promise<string>;
}

export interface PluginIo {
  out(text: string): void;
  err(text: string): void;
  /** Runs kubectl with these arguments, attached to the terminal; resolves to its exit code */
  kubectl(args: string[]): Promise<number>;
  /** Whether stdin is a terminal (isql: -t for kubectl exec) */
  interactive: boolean;
  now(): Date;
  /** Creates a directory (an error if it exists) */
  makeDir(path: string): Promise<void>;
  writeFile(path: string, content: string): Promise<void>;
  /** Runs kubectl with these arguments and returns what it printed (upgrade: measuring the volumes) */
  capture(args: string[]): Promise<{ code: number; stdout: string; stderr: string }>;
  sleep(ms: number): Promise<void>;
}

export class UsageError extends Error {}

export const USAGE = `kubectl firebird: manage cloudnative-firebird clusters

Usage: kubectl firebird <command> [arguments] [-n namespace] [--context context]

Commands:
  status <cluster>                          the cluster, its instances, replication, databases and backups
  promote <cluster> <instance> [--force]    switchover: promote a replica (targetPrimary annotation); with
                                            --force and the old primary, cancel a switchover still stopping writes
  restart <cluster> [instance]              rolling restart of the cluster (primary last), or restart one instance
  fence on|off <cluster> <instance|all>     fence (database full shutdown) or unfence instances
  hibernate on|off <cluster>                stop every instance keeping the volumes, or resume
  reconcile on|off <cluster>                resume, or pause the operator's reconciliation of the cluster
                                            (manual maintenance: nothing of it is changed meanwhile)
  maintenance on|off <cluster> [--no-reuse-pvc]
                                            node maintenance window: drains may evict the instances
                                            (the PodDisruptionBudget is removed), or end it; with
                                            --no-reuse-pvc an unschedulable replica gets a new volume
  reseed <cluster> <instance>               discard a replica's database and seed it again
  backup <cluster> [--type logical|physical|volumeSnapshot] [--level 0|1|2]
                   [--snapshot-class name] [--name backup-name] [--database firebird-database]
                   [--target primary|prefer-standby] [--verify|--no-verify]
                                            take an on-demand backup (FirebirdBackup)
  backups <cluster>                         the cluster's backups, newest first, and its schedules
  schedule on|off <cluster> <schedule>      resume or suspend a FirebirdScheduledBackup of the cluster
  restore <cluster> <backup> [--target file] [--name restore-name]
                                            restore a completed backup into a new database file
                                            (FirebirdRestore; the cluster database is never replaced)
  bench <cluster> [--clients n] [--transactions n] [--database firebird-database] [--keep] [--name job]
                                            load test through the primary Service: a Job of short
                                            read/write transactions, reporting transactions per second
  isql <cluster> [--replica | --instance i] [-- isql arguments]
                                            isql on the primary (or a replica), in the firebird container
  logs <cluster> [--instance i] [--container c] [--tail n] [-f]
                                            the logs of every instance (or one), each line prefixed with its pod
  destroy <cluster> <instance>              delete a replica's pod and volume: the operator re-creates it
                                            and seeds it again from the primary
  upgrade <cluster> --image ref | --major n [--apply] [--rate MiB/s] [--timeout s]
                                            dry run of a Firebird version change (spec.imageName, or the
                                            image catalog's major): the images' versions and on-disk
                                            structure, what a major upgrade converts, the free space each
                                            volume needs, the time offline and what would hold or stop it;
                                            --apply then makes the change, unless something stops it
  report <cluster> [--output dir] [--operator-namespace ns] [--no-logs]
                                            a support bundle: the cluster's resources, status, events,
                                            instance logs and the operator's log lines about it
  version [--operator-namespace ns]         the plugin's version, and the operator's (its Deployment's image)

An instance is its pod name (my-cluster-1) or its ordinal (1).`;

interface Parsed {
  positional: string[];
  flags: Map<string, string | true>;
  /** Arguments after "--" */
  rest: string[];
}

const VALUE_FLAGS = new Set(['namespace', 'context', 'type', 'level', 'name', 'snapshot-class', 'instance', 'container', 'tail', 'output', 'operator-namespace', 'database', 'target', 'clients', 'transactions', 'image', 'major', 'rate', 'timeout']);
const BOOLEAN_FLAGS = new Set(['replica', 'help', 'follow', 'no-logs', 'keep', 'no-reuse-pvc', 'verify', 'no-verify', 'force', 'apply']);
const SHORT: Record<string, string> = { n: 'namespace', f: 'follow', o: 'output' };

export function parseArgs(argv: string[]): Parsed {
  const positional: string[] = [];
  const flags = new Map<string, string | true>();
  let rest: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--') {
      rest = argv.slice(i + 1);
      break;
    }
    const long = /^--([a-z-]+)(?:=(.*))?$/.exec(arg);
    const short = /^-([a-z])$/.exec(arg);
    if (long || short) {
      const name = long ? long[1] : SHORT[short![1]];
      if (!name) throw new UsageError(`unknown flag ${arg}`);
      if (VALUE_FLAGS.has(name)) {
        const value = long?.[2] ?? argv[++i];
        if (value === undefined) throw new UsageError(`${arg} needs a value`);
        flags.set(name, value);
      } else if (BOOLEAN_FLAGS.has(name)) {
        flags.set(name, true);
      } else {
        throw new UsageError(`unknown flag ${arg}`);
      }
    } else {
      positional.push(arg);
    }
  }
  return { positional, flags, rest };
}

/** An instance argument: the pod name, or its ordinal */
export function instanceName(cluster: FirebirdCluster, arg: string): string {
  const name = cluster.metadata.name;
  const pod = /^\d+$/.test(arg) ? `${name}-${arg}` : arg;
  const ordinal = pod.startsWith(`${name}-`) ? pod.slice(name.length + 1) : '';
  if (!/^\d+$/.test(ordinal) || Number(ordinal) >= cluster.spec.instances) {
    throw new UsageError(`${arg} is not an instance of cluster ${name} (${name}-0 to ${name}-${cluster.spec.instances - 1})`);
  }
  return pod;
}

/** The primary: the operator's record, else the pod labelled primary, else ordinal 0 */
export function primaryOf(cluster: FirebirdCluster, pods: V1Pod[]): string {
  return (
    cluster.status?.replicationStatus?.primaryPod ??
    pods.find((p) => p.metadata?.labels?.[ROLE_LABEL] === 'primary')?.metadata?.name ??
    `${cluster.metadata.name}-0`
  );
}

/** The fenced instances the annotation lists ("*" for all) */
export function fencedList(cluster: FirebirdCluster): string[] {
  const raw = cluster.metadata.annotations?.[FENCED_INSTANCES_ANNOTATION];
  if (!raw || raw.trim() === '') return [];
  try {
    const parsed = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter((v): v is string => typeof v === 'string') : [];
  } catch {
    throw new UsageError(`the ${FENCED_INSTANCES_ANNOTATION} annotation is not a JSON list: ${raw}`);
  }
}

/** The annotation value after fencing or unfencing an instance (or every instance) */
export function nextFencedList(cluster: FirebirdCluster, on: boolean, target: string | '*'): string[] {
  const current = fencedList(cluster);
  const all = Array.from({ length: cluster.spec.instances }, (_, i) => `${cluster.metadata.name}-${i}`);
  if (target === '*') return on ? ['*'] : [];
  const expanded = current.includes('*') ? all : current;
  if (on) return expanded.includes(target) ? expanded : [...expanded, target].sort();
  return expanded.filter((p) => p !== target);
}

function table(rows: string[][]): string {
  const widths = rows[0].map((_, c) => Math.max(...rows.map((r) => (r[c] ?? '').length)));
  return rows.map((r) => r.map((cell, c) => (c === r.length - 1 ? cell : cell.padEnd(widths[c]))).join('  ')).join('\n');
}

function age(from: string | Date | undefined, now: Date): string {
  if (!from) return '-';
  const s = Math.max(0, Math.round((now.getTime() - new Date(from).getTime()) / 1000));
  if (s < 120) return `${s}s`;
  if (s < 3600) return `${Math.round(s / 60)}m`;
  if (s < 172800) return `${Math.round(s / 3600)}h`;
  return `${Math.round(s / 86400)}d`;
}

/** Backups of a cluster, newest first */
function ownBackups(backups: FirebirdBackup[], cluster: string): FirebirdBackup[] {
  const time = (b: FirebirdBackup) => new Date(b.status?.startTime ?? b.metadata.creationTimestamp ?? 0).getTime();
  return backups.filter((b) => b.spec.clusterName === cluster).sort((a, b) => time(b) - time(a));
}

/** The backups table of a cluster (kubectl firebird backups) */
export function formatBackups(backups: FirebirdBackup[], cluster: string, now: Date): string {
  const own = ownBackups(backups, cluster);
  if (own.length === 0) return `no backups of cluster ${cluster}`;
  const rows = [['NAME', 'TYPE', 'PHASE', 'STARTED', 'DURATION', 'DATABASE', 'LOCATION']];
  for (const b of own) {
    const type = b.spec.type === 'physical' ? `physical (level ${b.spec.level ?? 0})` : b.spec.type ?? 'logical';
    const started = b.status?.startTime;
    const done = b.status?.completionTime;
    rows.push([
      b.metadata.name,
      type,
      `${b.status?.phase ?? 'Pending'}${b.status?.verified ? ' (verified)' : ''}`,
      started ? `${age(started, now)} ago` : '-',
      started && done ? age(started, new Date(done)) : '-',
      b.spec.database ?? '(cluster)',
      b.status?.location ?? b.status?.volumeSnapshot?.name ?? b.status?.error ?? '-',
    ]);
  }
  return table(rows);
}

/** The schedules of a cluster: their next run from the operator's status, computed when not written yet; empty without any */
export function formatSchedules(scheduled: FirebirdScheduledBackup[], cluster: string, now: Date): string {
  const schedules = scheduled.filter((s) => s.spec.clusterName === cluster);
  if (schedules.length === 0) return '';
  const rows = [['NAME', 'SCHEDULE', 'TYPE', 'SUSPENDED', 'LAST CHECK', 'LAST SUCCESS', 'NEXT']];
  for (const s of schedules) {
    let next = '-';
    if (!s.spec.suspend) {
      try {
        const due = s.status?.nextScheduleTime ? new Date(s.status.nextScheduleTime) : nextCronTime(s.spec.schedule, now);
        if (due) next = due > now ? `in ${age(now.toISOString(), due)}` : 'due';
      } catch {
        next = '?';
      }
    }
    rows.push([
      s.metadata.name,
      s.spec.schedule,
      s.spec.type ?? 'logical',
      s.spec.suspend ? 'yes' : 'no',
      s.status?.lastCheckTime ? `${age(s.status.lastCheckTime, now)} ago` : '-',
      s.status?.lastSuccessfulTime ? `${age(s.status.lastSuccessfulTime, now)} ago` : '-',
      next,
    ]);
  }
  return table(rows);
}

/** The status report of a cluster */
export function formatStatus(
  cluster: FirebirdCluster,
  pods: V1Pod[],
  backups: FirebirdBackup[],
  scheduled: FirebirdScheduledBackup[],
  now: Date,
  databases: FirebirdDatabase[] = [],
): string {
  const { name, namespace = 'default' } = cluster.metadata;
  const status = cluster.status ?? {};
  const replication = cluster.spec.replication?.enabled === true;
  const primary = primaryOf(cluster, pods);
  const fenced = new Set(status.fencedInstances ?? []);
  const lag = new Map((status.replicationStatus?.replicas ?? []).map((r) => [r.name, r]));
  const lines: string[] = [];
  const field = (label: string, value: string | undefined) => {
    if (value !== undefined && value !== '') lines.push(`${`${label}:`.padEnd(14)}${value}`);
  };

  field('Cluster', `${namespace}/${name}`);
  field('Description', cluster.spec.description?.trim());
  field('Phase', `${status.phase ?? 'Unknown'}${status.phaseReason ? ` (${status.phaseReason})` : ''}`);
  field('Instances', `${status.readyInstances ?? 0}/${cluster.spec.instances} ready`);
  const catalog = cluster.spec.imageCatalogRef;
  field(
    'Image',
    cluster.spec.imageName ??
      (catalog
        ? `${status.image ?? '(not resolved)'} (${catalog.kind ?? 'FirebirdImageCatalog'} ${catalog.name}, Firebird ${catalog.major})`
        : status.image ?? 'operator default'),
  );
  field('Database', cluster.spec.databaseName ?? 'mydb.fdb');
  field('Primary', primary);
  if (status.writeService) field('Services', `${status.writeService} (read-write)${status.readService && status.readService !== status.writeService ? `, ${status.readService} (read-only)` : ''}`);
  if (status.lastSuccessfulBackup || status.lastFailedBackup) {
    const by = status.lastSuccessfulBackupByMethod ?? {};
    const parts = [
      status.lastSuccessfulBackup
        ? `last successful ${age(status.lastSuccessfulBackup, now)} ago${Object.keys(by).length > 1 ? ` (${Object.entries(by).map(([t, at]) => `${t} ${age(at!, now)} ago`).join(', ')})` : ''}`
        : undefined,
      status.firstRecoverabilityPoint ? `first recoverability point ${age(status.firstRecoverabilityPoint, now)} ago` : undefined,
      status.lastFailedBackup ? `last failed ${age(status.lastFailedBackup, now)} ago` : undefined,
    ].filter(Boolean);
    field('Backups', parts.join(', '));
  }
  if (replication) {
    const sync = cluster.spec.replication?.synchronous;
    const parts = [
      sync ? `synchronous (${sync.dataDurability ?? 'required'})` : 'asynchronous',
      status.replicationStatus?.lastArchivedSequence !== undefined
        ? `last archived segment ${status.replicationStatus.lastArchivedSequence}`
        : undefined,
      cluster.spec.replication?.failover?.enabled ? 'automatic failover' : undefined,
    ].filter(Boolean);
    field('Replication', parts.join(', '));
  } else {
    field('Replication', 'off');
  }
  if (status.switchover) {
    const s = status.switchover;
    field(s.kind === 'failover' ? 'Failover' : 'Switchover', `${s.from} -> ${s.target || '(electing)'}: ${s.phase}${s.message ? ` (${s.message})` : ''}`);
  }
  if (status.replicaCluster) {
    const r = status.replicaCluster;
    field('Replica of', `${r.phase}${r.appliedSegment !== undefined ? `, applied segment ${r.appliedSegment}` : ''}${r.archivedSegment !== undefined ? ` of ${r.archivedSegment}` : ''}`);
  }
  if (status.majorUpgrade) field('Upgrade', `${status.majorUpgrade.phase ?? ''} ${status.majorUpgrade.from ?? ''} -> ${status.majorUpgrade.to ?? ''}`.trim());
  if (cluster.spec.hibernated) field('Hibernated', 'yes');
  field('Paused', reconciliationPaused(cluster));
  if (cluster.spec.nodeMaintenanceWindow?.inProgress) {
    field('Maintenance', `node maintenance window in progress (no PodDisruptionBudget${cluster.spec.nodeMaintenanceWindow.reusePVC === false ? ', new volumes for unschedulable replicas' : ''})`);
  }
  if (fenced.size > 0) field('Fenced', [...fenced].join(', '));
  if (status.reseedingInstances?.length) field('Re-seeding', status.reseedingInstances.join(', '));

  lines.push('', 'Instances:');
  const rows = [['NAME', 'ROLE', 'READY', 'STATUS', 'NODE', 'APPLIED', 'LAG', 'AGE']];
  const byOrdinal = [...pods].sort((a, b) => (a.metadata?.name ?? '').localeCompare(b.metadata?.name ?? '', undefined, { numeric: true }));
  for (const pod of byOrdinal) {
    const pod_name = pod.metadata?.name ?? '';
    const replica = lag.get(pod_name);
    const role = pod_name === primary ? 'primary' : replication ? 'replica' : 'instance';
    rows.push([
      pod_name,
      fenced.has(pod_name) ? `${role} (fenced)` : role,
      isPodReady(pod) ? 'true' : 'false',
      pod.metadata?.deletionTimestamp ? 'Terminating' : pod.status?.phase ?? 'Unknown',
      pod.spec?.nodeName ?? '-',
      replica?.appliedSequence !== undefined ? String(replica.appliedSequence) : '-',
      replica
        ? replica.error
          ? `error: ${replica.error}`
          : `${replica.lagSegments ?? 0} seg / ${replica.lagSeconds ?? 0}s`
        : '-',
      age(pod.metadata?.creationTimestamp, now),
    ]);
  }
  lines.push(rows.length > 1 ? table(rows) : '(no instance pods)');

  const ownDatabases = databases.filter((d) => d.spec.clusterName === name);
  if (ownDatabases.length > 0) {
    lines.push('', 'Databases:');
    const databaseRows = [['NAME', 'PATH', 'PHASE', 'RECLAIM']];
    for (const d of ownDatabases) {
      databaseRows.push([
        d.metadata.name,
        d.status?.path ?? `/var/lib/firebird/data/${d.spec.databaseName ?? `${d.metadata.name}.fdb`}`,
        d.status?.phase ?? 'Pending',
        d.spec.reclaimPolicy ?? 'retain',
      ]);
    }
    lines.push(table(databaseRows));
  }

  const own = ownBackups(backups, name).slice(0, 5);
  lines.push('', 'Backups (latest 5):');
  if (own.length === 0) {
    lines.push('(none)');
  } else {
    const backupRows = [['NAME', 'TYPE', 'PHASE', 'STARTED', 'LOCATION']];
    for (const b of own) {
      backupRows.push([
        b.metadata.name,
        b.spec.type ?? 'logical',
        b.status?.phase ?? 'Pending',
        b.status?.startTime ? `${age(b.status.startTime, now)} ago` : '-',
        b.status?.location ?? b.status?.error ?? '-',
      ]);
    }
    lines.push(table(backupRows));
  }
  const scheduleTable = formatSchedules(scheduled, name, now);
  if (scheduleTable) lines.push('', 'Scheduled backups:', scheduleTable);
  const conditions = (status.conditions ?? []).filter((c) => c.status !== 'True' || c.type === 'Ready');
  if (conditions.length > 0) {
    lines.push('', 'Conditions:');
    for (const c of conditions) lines.push(`  ${c.type}=${c.status}${c.reason ? ` ${c.reason}` : ''}${c.message ? `: ${c.message}` : ''}`);
  }
  return lines.join('\n');
}

function need(parsed: Parsed, count: number, usage: string): string[] {
  if (parsed.positional.length < count + 1) throw new UsageError(`usage: kubectl firebird ${usage}`);
  if (parsed.positional.length > count + 1) throw new UsageError(`unexpected argument ${parsed.positional[count + 1]}; usage: kubectl firebird ${usage}`);
  return parsed.positional.slice(1);
}

/** The version an image reference carries as its tag (`latest` without one; a digest alone has none) */
export function imageVersion(image: string): string {
  const [ref] = image.split('@');
  const tag = ref.slice(ref.lastIndexOf('/') + 1).split(':')[1];
  return tag ?? (ref === image ? 'latest' : 'unknown');
}

/**
 * The operator's version from its Deployments (`app.kubernetes.io/name=cloudnative-firebird`,
 * component operator) in a namespace, one line each, and a warning when the plugin's version and
 * the operator's are both releases that differ.
 */
export async function operatorVersion(api: PluginApi, namespace: string): Promise<{ lines: string[]; warning?: string }> {
  let deployments: V1Deployment[];
  try {
    deployments = await api.listDeployments(namespace, `${OPERATOR_SELECTOR},app.kubernetes.io/component=operator`);
  } catch (err) {
    return { lines: [`operator: cannot read the Deployments of namespace ${namespace} (${apiErrorMessage(err)}); --operator-namespace selects another`] };
  }
  if (deployments.length === 0) return { lines: [`operator: none in namespace ${namespace} (--operator-namespace selects another)`] };
  const lines: string[] = [];
  let warning: string | undefined;
  for (const d of deployments) {
    const image = d.spec?.template?.spec?.containers?.[0]?.image ?? 'unknown';
    const version = imageVersion(image);
    lines.push(`operator ${version} (${image}; ${d.status?.readyReplicas ?? 0}/${d.spec?.replicas ?? 0} ready; ${namespace}/${d.metadata?.name})`);
    if (/^\d+\.\d+\.\d+$/.test(version) && version !== PLUGIN_VERSION) {
      warning = `warning: the plugin (${PLUGIN_VERSION}) and the operator (${version}) differ: use the plugin of the operator's version`;
    }
  }
  return { lines, warning };
}

/**
 * The report's versions.txt: the plugin, the operator (as `version` prints it), the Kubernetes
 * server, and the images the cluster runs (status.image, and each instance pod's firebird container)
 */
export async function formatVersions(api: PluginApi, operatorNamespace: string, cluster: FirebirdCluster, pods: V1Pod[]): Promise<string> {
  const lines = [`kubectl-firebird ${PLUGIN_VERSION}`];
  const operator = await operatorVersion(api, operatorNamespace);
  lines.push(...operator.lines);
  if (operator.warning) lines.push(operator.warning);
  try {
    lines.push(`kubernetes ${await api.serverVersion()}`);
  } catch (err) {
    lines.push(`kubernetes: cannot read the server version (${apiErrorMessage(err)})`);
  }
  lines.push(`firebird ${cluster.status?.image ?? cluster.spec.imageName ?? 'unknown'} (status.image)`);
  for (const pod of pods) {
    const image = pod.spec?.containers?.find((c) => c.name === 'firebird')?.image;
    if (image) lines.push(`  ${pod.metadata?.name}: ${image}`);
  }
  return `${lines.join('\n')}\n`;
}

function onOff(value: string, usage: string): boolean {
  if (value === 'on') return true;
  if (value === 'off') return false;
  throw new UsageError(`expected on or off, got ${value}; usage: kubectl firebird ${usage}`);
}

/** The API server's message of a failed request (its Status body), or the error's own */
export function apiErrorMessage(err: unknown): string {
  const e = err as { code?: number; statusCode?: number; body?: unknown; message?: string };
  let body = e.body;
  if (typeof body === 'string') {
    try {
      body = JSON.parse(body);
    } catch {
      // not a Status
    }
  }
  const message = (body as { message?: string } | undefined)?.message;
  if (message) return message;
  if ((e.code ?? e.statusCode) === 404) return 'not found';
  return e.message ?? String(err);
}

/** Runs one plugin command; resolves to the exit code */
export async function run(argv: string[], api: PluginApi, io: PluginIo, defaultNamespace: string): Promise<number> {
  try {
    const parsed = parseArgs(argv);
    const command = parsed.positional[0];
    if (!command || parsed.flags.has('help') || command === 'help') {
      io.out(USAGE);
      return command || parsed.flags.has('help') ? 0 : 1;
    }
    const namespace = (parsed.flags.get('namespace') as string | undefined) ?? defaultNamespace;
    const context = parsed.flags.get('context') as string | undefined;

    switch (command) {
      case 'version': {
        io.out(`kubectl-firebird ${PLUGIN_VERSION}`);
        const operatorNamespace = (parsed.flags.get('operator-namespace') as string | undefined) ?? OPERATOR_NAMESPACE;
        const { lines, warning } = await operatorVersion(api, operatorNamespace);
        for (const line of lines) io.out(line);
        if (warning) io.err(warning);
        return 0;
      }

      case 'status': {
        const [name] = need(parsed, 1, 'status <cluster>');
        const cluster = await api.getCluster(namespace, name);
        const [pods, backups, scheduled, databases] = await Promise.all([
          api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`),
          api.listBackups(namespace),
          api.listScheduledBackups(namespace),
          // an operator without the FirebirdDatabase CRD: no databases
          api.listDatabases(namespace).catch(() => [] as FirebirdDatabase[]),
        ]);
        io.out(formatStatus(cluster, pods, backups, scheduled, io.now(), databases));
        return 0;
      }

      case 'promote': {
        const [name, arg] = need(parsed, 2, 'promote <cluster> <instance>');
        const cluster = await api.getCluster(namespace, name);
        if (cluster.spec.replication?.enabled !== true) throw new UsageError(`cluster ${name} has no replication: there is no replica to promote`);
        const target = instanceName(cluster, arg);
        const force = parsed.flags.has('force');
        // a switchover or failover in progress (CloudNativePG #11956): not changed by accident; a
        // planned switchover still stopping writes is cancelled with --force and the old primary
        const running = cluster.status?.switchover;
        if (running && ['Electing', 'Stopping', 'Promoting'].includes(running.phase)) {
          const what = running.kind === 'failover' ? `a failover from ${running.from}` : `a switchover from ${running.from} to ${running.target}`;
          const cancellable = running.kind !== 'failover' && running.phase === 'Stopping';
          if (!force || !cancellable || target !== running.from) {
            throw new UsageError(
              `${what} is in progress (${running.phase}${running.cancelling ? ', cancelling' : ''}): ` +
                (cancellable
                  ? `wait for it, or cancel it with kubectl firebird promote --force ${name} ${running.from}`
                  : `it can no longer be cancelled; wait for it (kubectl firebird status ${name})`),
            );
          }
          await api.patchCluster(namespace, name, { metadata: { annotations: { [TARGET_PRIMARY_ANNOTATION]: running.from } } });
          io.out(`switchover of cluster ${name} cancelled: ${running.from} stays primary unless ${running.target} was promoted already (kubectl firebird status ${name} follows it)`);
          return 0;
        }
        if (force) io.err('warning: --force only cancels a switchover in progress; there is none: requesting a switchover');
        const pods = await api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`);
        const primary = primaryOf(cluster, pods);
        if (target === primary) throw new UsageError(`${target} is the primary already`);
        const pod = pods.find((p) => p.metadata?.name === target);
        if (!pod || !isPodReady(pod)) io.err(`warning: ${target} is not ready; the switchover waits for it`);
        await api.patchCluster(namespace, name, { metadata: { annotations: { [TARGET_PRIMARY_ANNOTATION]: target } } });
        io.out(`switchover of cluster ${name} requested: ${primary} -> ${target} (kubectl firebird status ${name} follows it)`);
        return 0;
      }

      case 'restart': {
        const args = parsed.positional.slice(1);
        if (args.length < 1 || args.length > 2) throw new UsageError('usage: kubectl firebird restart <cluster> [instance]');
        const cluster = await api.getCluster(namespace, args[0]);
        if (args.length === 2) {
          const pod = instanceName(cluster, args[1]);
          await api.deletePod(namespace, pod);
          io.out(`instance ${pod} restarting`);
        } else {
          // the StatefulSet's pod template changes: the operator's rolling update restarts the
          // replicas, then the primary (kubectl rollout restart's annotation)
          await api.patchStatefulSet(namespace, args[0], {
            spec: { template: { metadata: { annotations: { [RESTARTED_AT_ANNOTATION]: io.now().toISOString() } } } },
          });
          io.out(`rolling restart of cluster ${args[0]} requested`);
        }
        return 0;
      }

      case 'fence': {
        const [mode, name, arg] = need(parsed, 3, 'fence on|off <cluster> <instance|all>');
        const on = onOff(mode, 'fence on|off <cluster> <instance|all>');
        const cluster = await api.getCluster(namespace, name);
        const target = arg === 'all' || arg === '*' ? '*' : instanceName(cluster, arg);
        const next = nextFencedList(cluster, on, target);
        await api.patchCluster(namespace, name, {
          metadata: { annotations: { [FENCED_INSTANCES_ANNOTATION]: next.length > 0 ? JSON.stringify(next) : null } },
        });
        io.out(next.length > 0 ? `fenced instances of ${name}: ${next.join(', ')}` : `no instance of ${name} is fenced`);
        return 0;
      }

      case 'hibernate': {
        const [mode, name] = need(parsed, 2, 'hibernate on|off <cluster>');
        const on = onOff(mode, 'hibernate on|off <cluster>');
        await api.getCluster(namespace, name);
        await api.patchCluster(namespace, name, { spec: { hibernated: on } });
        io.out(on ? `cluster ${name} hibernating (its volumes are kept)` : `cluster ${name} resuming`);
        return 0;
      }

      case 'reconcile': {
        const [mode, name] = need(parsed, 2, 'reconcile on|off <cluster>');
        const on = onOff(mode, 'reconcile on|off <cluster>');
        const cluster = await api.getCluster(namespace, name);
        // on: both pausing annotations go (reconciliationDisabled pauses a cluster as it does the other resources)
        await api.patchCluster(namespace, name, {
          metadata: {
            annotations: on ? { [RECONCILIATION_LOOP_ANNOTATION]: null, [RECONCILIATION_DISABLED_ANNOTATION]: null } : { [RECONCILIATION_LOOP_ANNOTATION]: 'disabled' },
          },
        });
        if (!on) {
          io.out(`reconciliation of ${name} paused: the operator changes nothing of it until kubectl firebird reconcile on ${name}`);
        } else if (cluster.spec.suspended) {
          io.out(`the annotation is removed, but ${name} stays paused by spec.suspended`);
        } else {
          io.out(`reconciliation of ${name} resumed`);
        }
        return 0;
      }

      case 'maintenance': {
        const [mode, name] = need(parsed, 2, 'maintenance on|off <cluster> [--no-reuse-pvc]');
        const on = onOff(mode, 'maintenance on|off <cluster> [--no-reuse-pvc]');
        const newVolumes = parsed.flags.has('no-reuse-pvc');
        if (newVolumes && !on) throw new UsageError('--no-reuse-pvc is for maintenance on');
        const cluster = await api.getCluster(namespace, name);
        if (newVolumes && cluster.spec.replication?.enabled !== true) {
          throw new UsageError(`cluster ${name} has no replication: an instance with a new volume would come back with an empty database`);
        }
        // reusePVC is set for the window it opens, and removed (the default, true) otherwise
        await api.patchCluster(namespace, name, { spec: { nodeMaintenanceWindow: { inProgress: on, reusePVC: on && newVolumes ? false : null } } });
        io.out(
          on
            ? `node maintenance window of ${name} started: node drains may evict its instances${cluster.spec.instances > 1 ? '' : ' (a single instance has no PodDisruptionBudget anyway)'}${newVolumes ? '; a replica that cannot be scheduled gets a new volume' : ''}; kubectl firebird maintenance off ${name} ends it`
            : `node maintenance window of ${name} ended: the PodDisruptionBudget protects its instances again`,
        );
        return 0;
      }

      case 'reseed': {
        const [name, arg] = need(parsed, 2, 'reseed <cluster> <instance>');
        const cluster = await api.getCluster(namespace, name);
        if (cluster.spec.replication?.enabled !== true) throw new UsageError(`cluster ${name} has no replication: only replicas are re-seeded`);
        const target = instanceName(cluster, arg);
        const pods = await api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`);
        if (target === primaryOf(cluster, pods)) throw new UsageError(`${target} is the primary: only replicas are re-seeded`);
        await api.patchPod(namespace, target, { metadata: { annotations: { [RESEED_ANNOTATION]: 'true' } } });
        io.out(`re-seed of ${target} requested: its database is discarded and seeded again`);
        return 0;
      }

      case 'backup': {
        const [name] = need(parsed, 1, 'backup <cluster> [--type logical|physical|volumeSnapshot] [--level n] [--snapshot-class c] [--name n] [--target t] [--verify|--no-verify]');
        const cluster = await api.getCluster(namespace, name);
        const type = (parsed.flags.get('type') as string | undefined) ?? 'logical';
        if (!['logical', 'physical', 'volumeSnapshot'].includes(type)) throw new UsageError(`--type must be logical, physical or volumeSnapshot, got ${type}`);
        const levelFlag = parsed.flags.get('level') as string | undefined;
        if (levelFlag !== undefined && (type !== 'physical' || !['0', '1', '2'].includes(levelFlag))) {
          throw new UsageError('--level is 0, 1 or 2, for physical backups');
        }
        const snapshotClass = parsed.flags.get('snapshot-class') as string | undefined;
        if (snapshotClass && type !== 'volumeSnapshot') throw new UsageError('--snapshot-class is for volumeSnapshot backups');
        const database = parsed.flags.get('database') as string | undefined;
        if (database && type === 'volumeSnapshot') throw new UsageError('--database (a FirebirdDatabase) is for logical and physical backups (a volume snapshot covers the whole volume)');
        // the cluster's backup settings, as its scheduled backups have them (CloudNativePG #11733):
        // the flags override them; target applies to Job backups, verify to logical ones
        const targetFlag = parsed.flags.get('target') as string | undefined;
        if (targetFlag !== undefined && !['primary', 'prefer-standby'].includes(targetFlag)) {
          throw new UsageError(`--target must be primary or prefer-standby, got ${targetFlag}`);
        }
        if (targetFlag !== undefined && type === 'volumeSnapshot') throw new UsageError('--target is for logical and physical backups (a volume snapshot is of the primary)');
        if (parsed.flags.has('verify') && parsed.flags.has('no-verify')) throw new UsageError('--verify and --no-verify exclude each other');
        if (parsed.flags.has('verify') && type !== 'logical') throw new UsageError('--verify is for logical backups');
        const target = type === 'volumeSnapshot' ? undefined : ((targetFlag as FirebirdBackup['spec']['target']) ?? cluster.spec.backup?.target);
        const verify =
          type !== 'logical' ? undefined : parsed.flags.has('verify') ? true : parsed.flags.has('no-verify') ? undefined : cluster.spec.backup?.verify || undefined;
        const stamp = io.now().toISOString().replace(/[-:T]/g, '').slice(0, 14);
        const backupName = (parsed.flags.get('name') as string | undefined) ?? `${cluster.metadata.name}-${stamp}`;
        // the backup's own object store, as the cluster's scheduled backups have it
        const s3 = type !== 'volumeSnapshot' ? cluster.spec.backup?.s3 : undefined;
        const azureBlob = type !== 'volumeSnapshot' ? cluster.spec.backup?.azureBlob : undefined;
        const gcs = type !== 'volumeSnapshot' ? cluster.spec.backup?.gcs : undefined;
        // named here: the plugin loads none of the operator's Job builders (their scripts are not in its build)
        const store = s3 ? `s3://${s3.bucket}` : azureBlob ? `azure://${azureBlob.storageAccount}/${azureBlob.container}` : gcs ? `gs://${gcs.bucket}` : undefined;
        const body: FirebirdBackup = {
          apiVersion: `${API_GROUP}/${API_VERSION}` as FirebirdBackup['apiVersion'],
          kind: 'FirebirdBackup',
          metadata: { name: backupName, namespace },
          spec: {
            clusterName: name,
            type: type as FirebirdBackup['spec']['type'],
            ...(levelFlag !== undefined ? { level: Number(levelFlag) as 0 | 1 | 2 } : {}),
            ...(s3 ? { s3 } : {}),
            ...(azureBlob ? { azureBlob } : {}),
            ...(gcs ? { gcs } : {}),
            ...(snapshotClass ? { volumeSnapshot: { className: snapshotClass } } : {}),
            ...(database ? { database } : {}),
            ...(target ? { target } : {}),
            ...(verify ? { verify } : {}),
          },
        };
        await api.createBackup(namespace, body);
        const details = [
          `${type}${database ? ` of FirebirdDatabase ${database}` : ''}`,
          ...(store ? [`to ${store}`] : []),
          ...(target === 'prefer-standby' ? ['from a replica if one is ready'] : []),
          ...(verify ? ['verified'] : []),
        ];
        io.out(`FirebirdBackup ${backupName} created (${details.join(', ')}); kubectl get firebirdbackup ${backupName} -n ${namespace} -w`);
        return 0;
      }

      case 'backups': {
        const [name] = need(parsed, 1, 'backups <cluster>');
        await api.getCluster(namespace, name);
        const [backups, scheduled] = await Promise.all([api.listBackups(namespace), api.listScheduledBackups(namespace)]);
        const now = io.now();
        const schedules = formatSchedules(scheduled, name, now);
        io.out(formatBackups(backups, name, now) + (schedules ? `\n\nScheduled backups:\n${schedules}` : ''));
        return 0;
      }

      case 'schedule': {
        const usage = 'schedule on|off <cluster> <schedule>';
        const [mode, name, scheduleName] = need(parsed, 3, usage);
        const on = onOff(mode, usage);
        await api.getCluster(namespace, name);
        const schedule = (await api.listScheduledBackups(namespace)).find((s) => s.metadata.name === scheduleName);
        if (!schedule) throw new UsageError(`no FirebirdScheduledBackup ${scheduleName} in namespace ${namespace} (kubectl firebird backups ${name})`);
        if (schedule.spec.clusterName !== name) throw new UsageError(`${scheduleName} is a schedule of cluster ${schedule.spec.clusterName}, not ${name}`);
        // on: the field goes (the default); off: suspend
        await api.patchScheduledBackup(namespace, scheduleName, { spec: { suspend: on ? null : true } });
        io.out(on ? `schedule ${scheduleName} resumed (${schedule.spec.schedule})` : `schedule ${scheduleName} suspended: no backups until it is resumed`);
        return 0;
      }

      case 'restore': {
        const usage = 'restore <cluster> <backup> [--target file] [--name restore-name]';
        const [name, backupName] = need(parsed, 2, usage);
        await api.getCluster(namespace, name);
        const backup = (await api.listBackups(namespace)).find((b) => b.metadata.name === backupName);
        if (!backup) throw new UsageError(`no FirebirdBackup ${backupName} in namespace ${namespace} (kubectl firebird backups ${name})`);
        if (backup.spec.clusterName !== name) throw new UsageError(`${backupName} is a backup of cluster ${backup.spec.clusterName}, not ${name}`);
        if (backup.spec.type === 'volumeSnapshot') {
          throw new UsageError(`${backupName} is a volume snapshot: a new cluster bootstraps from it (spec.bootstrap.recovery.volumeSnapshot)`);
        }
        if (backup.status?.phase !== 'Completed') {
          throw new UsageError(`${backupName} is ${backup.status?.phase ?? 'Pending'}: only a completed backup can be restored`);
        }
        const target = parsed.flags.get('target') as string | undefined;
        const stamp = io.now().toISOString().replace(/[-:T]/g, '').slice(0, 14);
        const restoreName = (parsed.flags.get('name') as string | undefined) ?? `${backupName}-restore-${stamp}`.slice(0, 253);
        const body: FirebirdRestore = {
          apiVersion: `${API_GROUP}/${API_VERSION}` as FirebirdRestore['apiVersion'],
          kind: 'FirebirdRestore',
          metadata: { name: restoreName, namespace },
          spec: { clusterName: name, backupName, ...(target ? { targetDatabase: target } : {}) },
        };
        await api.createRestore(namespace, body);
        io.out(
          `FirebirdRestore ${restoreName} created: ${backupName} into ${target ?? `restore-${restoreName}.fdb`} on the primary; kubectl get firebirdrestore ${restoreName} -n ${namespace} -w`,
        );
        return 0;
      }

      case 'bench': {
        const [name] = need(parsed, 1, 'bench <cluster> [--clients n] [--transactions n] [--database d] [--keep] [--name job]');
        const cluster = await api.getCluster(namespace, name);
        if (cluster.spec.hibernated) throw new UsageError(`cluster ${name} is hibernated`);
        const count = (flag: string, fallback: number, max: number) => {
          const raw = (parsed.flags.get(flag) as string | undefined) ?? String(fallback);
          if (!/^\d+$/.test(raw) || Number(raw) < 1 || Number(raw) > max) throw new UsageError(`--${flag} must be a number from 1 to ${max}, got ${raw}`);
          return Number(raw);
        };
        const clients = count('clients', 4, 64);
        const transactions = count('transactions', 1000, 1000000);
        // a FirebirdDatabase of the cluster, or the cluster database
        const databaseName = parsed.flags.get('database') as string | undefined;
        let databaseFile = cluster.spec.databaseName ?? 'mydb.fdb';
        if (databaseName) {
          const database = (await api.listDatabases(namespace)).find((d) => d.metadata.name === databaseName);
          if (!database || database.spec.clusterName !== name) throw new UsageError(`no FirebirdDatabase ${databaseName} of cluster ${name}`);
          databaseFile = database.spec.databaseName ?? `${database.metadata.name}.fdb`;
        }
        const stamp = io.now().toISOString().replace(/[-:T]/g, '').slice(0, 14);
        const jobName = (parsed.flags.get('name') as string | undefined) ?? `${name}-bench-${stamp}`.slice(0, 63);
        await api.createJob(namespace, buildBenchJob(cluster, { clients, transactions, databaseFile, jobName, keep: parsed.flags.has('keep') }));
        io.out(
          `Job ${jobName} created: ${clients} clients x ${transactions} transactions against ${name}:/var/lib/firebird/data/${databaseFile} ` +
            `(table ${BENCH_TABLE}${parsed.flags.has('keep') ? ', kept afterwards' : ', dropped afterwards'}); its result: kubectl logs -f job/${jobName} -n ${namespace}`,
        );
        return 0;
      }

      case 'isql': {
        const [name] = need(parsed, 1, 'isql <cluster> [--replica | --instance i] [-- isql arguments]');
        const cluster = await api.getCluster(namespace, name);
        const pods = await api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`);
        const primary = primaryOf(cluster, pods);
        let target = primary;
        const instance = parsed.flags.get('instance') as string | undefined;
        if (instance) {
          target = instanceName(cluster, instance);
        } else if (parsed.flags.has('replica')) {
          const replica = pods.find((p) => p.metadata?.name !== primary && isPodReady(p));
          if (!replica) throw new UsageError(`cluster ${name} has no ready replica`);
          target = replica.metadata!.name!;
        }
        const database = `/var/lib/firebird/data/${cluster.spec.databaseName ?? 'mydb.fdb'}`;
        // the container's ISC_USER / ISC_PASSWORD (SYSDBA) authenticate the local connection
        return io.kubectl([
          ...(context ? ['--context', context] : []),
          '-n',
          namespace,
          'exec',
          io.interactive ? '-it' : '-i',
          target,
          '-c',
          'firebird',
          '--',
          'isql',
          ...parsed.rest,
          `localhost:${database}`,
        ]);
      }

      case 'logs': {
        const [name] = need(parsed, 1, 'logs <cluster> [--instance i] [--container c] [--tail n] [-f]');
        const cluster = await api.getCluster(namespace, name);
        const container = (parsed.flags.get('container') as string | undefined) ?? 'firebird';
        const tail = (parsed.flags.get('tail') as string | undefined) ?? '-1';
        if (!/^(-1|\d+)$/.test(tail)) throw new UsageError(`--tail must be a number of lines (or -1 for all), got ${tail}`);
        const instance = parsed.flags.get('instance') as string | undefined;
        const target = instance
          ? [instanceName(cluster, instance)]
          : [
              '-l',
              `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`,
              '--prefix',
              // one stream per instance (kubectl's default limit is 5)
              `--max-log-requests=${Math.max(cluster.spec.instances, 1)}`,
            ];
        return io.kubectl([
          ...(context ? ['--context', context] : []),
          '-n',
          namespace,
          'logs',
          ...target,
          '-c',
          container,
          `--tail=${tail}`,
          ...(parsed.flags.has('follow') ? ['-f'] : []),
        ]);
      }

      case 'destroy': {
        const [name, arg] = need(parsed, 2, 'destroy <cluster> <instance>');
        const cluster = await api.getCluster(namespace, name);
        // the operator re-creates the volume of replicas only: any other instance would come back empty
        if (cluster.spec.replication?.enabled !== true) {
          throw new UsageError(`cluster ${name} has no replication: a destroyed instance would come back with an empty database`);
        }
        if (cluster.spec.hibernated) throw new UsageError(`cluster ${name} is hibernated`);
        const target = instanceName(cluster, arg);
        const pods = await api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`);
        if (target === primaryOf(cluster, pods)) throw new UsageError(`${target} is the primary: promote another instance first (kubectl firebird promote)`);
        if (!pods.some((p) => p.metadata?.name === target)) throw new UsageError(`${target} has no pod: there is nothing to destroy`);
        await api.patchPod(namespace, target, { metadata: { annotations: { [RESEED_ANNOTATION]: RESEED_VOLUME } } });
        io.out(`${target} destroyed: the operator deletes its pod and volume and seeds a new one from the primary (kubectl firebird status ${name} follows it)`);
        return 0;
      }

      case 'upgrade': {
        const usage = 'upgrade <cluster> --image ref | --major n [--apply] [--rate MiB/s] [--timeout s]';
        const [name] = need(parsed, 1, usage);
        const cluster = await api.getCluster(namespace, name);
        const image = parsed.flags.get('image') as string | undefined;
        const majorFlag = parsed.flags.get('major') as string | undefined;
        const number = (flag: string, raw: string | undefined, max: number) => {
          if (raw === undefined) return undefined;
          if (!/^\d+(\.\d+)?$/.test(raw) || Number(raw) <= 0 || Number(raw) > max) throw new UsageError(`--${flag} must be a number above 0, up to ${max}, got ${raw}`);
          return Number(raw);
        };
        const rateMiB = number('rate', parsed.flags.get('rate') as string | undefined, 100000);
        const timeout = number('timeout', parsed.flags.get('timeout') as string | undefined, 3600) ?? 300;

        // the target image, and the spec change that names it
        const catalog = cluster.spec.imageCatalogRef;
        let to: string;
        let change: string;
        let patch: object;
        if (catalog) {
          if (image || !majorFlag) {
            throw new UsageError(`cluster ${name} takes its image from ${catalog.kind ?? 'FirebirdImageCatalog'} ${catalog.name}: give --major (or edit the catalog's entry for Firebird ${catalog.major})`);
          }
          if (!/^\d+$/.test(majorFlag)) throw new UsageError(`--major must be a Firebird major version, got ${majorFlag}`);
          const major = Number(majorFlag);
          const kind = catalog.kind ?? 'FirebirdImageCatalog';
          const found = await api.getImageCatalog(kind, namespace, catalog.name);
          const entry = (found.spec?.images ?? []).find((i) => i.major === major);
          if (!entry) throw new UsageError(`${kind} ${catalog.name} has no image for Firebird ${major}`);
          to = entry.image;
          change = `spec.imageCatalogRef.major: ${catalog.major} -> ${major} (${kind} ${catalog.name}: ${to})`;
          patch = { spec: { imageCatalogRef: { major } } };
        } else {
          if (majorFlag || !image) throw new UsageError(`cluster ${name} names its image: give --image (--major is for clusters with spec.imageCatalogRef)`);
          if (/\s/.test(image)) throw new UsageError(`--image must be an image reference, got ${image}`);
          to = image;
          change = `spec.imageName: ${cluster.spec.imageName ?? '(the operator default)'} -> ${to}`;
          patch = { spec: { imageName: to } };
        }

        // what the instances run: the StatefulSet's image, as the operator compares it
        let from: string | undefined;
        try {
          const statefulSet = await api.getStatefulSet(namespace, name);
          from = statefulSet.spec?.template?.spec?.containers?.find((c) => c.name === 'firebird')?.image;
        } catch {
          // not created yet
        }
        from = from ?? cluster.status?.image ?? cluster.spec.imageName;
        if (!from) throw new UsageError(`cluster ${name} has no instances yet: change its image directly`);
        if (from === to) {
          io.out(`cluster ${name} already runs ${to}: nothing to change`);
          return 0;
        }

        const pods = await api.listPods(namespace, `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`);
        const [databases, scheduled] = await Promise.all([
          api.listDatabases(namespace).catch(() => [] as FirebirdDatabase[]),
          api.listScheduledBackups(namespace).catch(() => [] as FirebirdScheduledBackup[]),
        ]);
        const check = await checkImages(api, io, cluster, from, to, timeout);
        // the cluster and security databases; the measuring script adds every other data file
        const files = [`/var/lib/firebird/data/${cluster.spec.databaseName ?? 'mydb.fdb'}`, SECURITY_DB];
        const upgrading = !('error' in check) && Number(check.to.ods.split('.')[0]) > Number(check.from.ods.split('.')[0]);
        const plan = upgradePlan({
          cluster,
          from,
          to,
          change,
          check,
          primary: cluster.spec.replication?.enabled ? primaryOf(cluster, pods) : undefined,
          volumes: upgrading ? await measureVolumes(io, cluster, pods, files, context) : [],
          databases,
          rate: conversionRate(scheduled, name, rateMiB),
          paused: reconciliationPaused(cluster),
        });
        for (const line of plan.lines) io.out(line);
        if (plan.warnings.length > 0) io.out(['', 'Warnings:', ...plan.warnings.map((w) => `  - ${w}`)].join('\n'));
        if (plan.blockers.length > 0) io.out(['', 'Blocking:', ...plan.blockers.map((b) => `  - ${b}`)].join('\n'));
        if (!parsed.flags.has('apply')) {
          io.out('');
          io.out(plan.blockers.length > 0 ? 'Not ready: resolve what is blocking first.' : `Dry run only: --apply makes the change (kubectl firebird upgrade ${name} ${catalog ? `--major ${majorFlag}` : `--image ${to}`} --apply).`);
          return plan.blockers.length > 0 ? 1 : 0;
        }
        if (plan.blockers.length > 0) {
          io.err('error: not applied: resolve what is blocking first');
          return 1;
        }
        await api.patchCluster(namespace, name, patch);
        io.out('');
        io.out(
          `Applied (${change}): the operator checks the image again and ${plan.kind === 'Upgrade' ? 'starts the major upgrade' : 'rolls it out'}; kubectl firebird status ${name} follows it.`,
        );
        return 0;
      }

      case 'report': {
        const [name] = need(parsed, 1, 'report <cluster> [--output dir] [--operator-namespace ns] [--no-logs]');
        const cluster = await api.getCluster(namespace, name);
        const stamp = io.now().toISOString().replace(/[-:T]/g, '').slice(0, 14);
        const dir = (parsed.flags.get('output') as string | undefined) ?? `report-${name}-${stamp}`;
        const withLogs = !parsed.flags.has('no-logs');
        await io.makeDir(dir);
        const written: string[] = [];
        const errors: string[] = [];
        // one file per item: what cannot be read (permissions, a CRD not installed) is listed in errors.txt
        const file = async (path: string, produce: () => Promise<string>) => {
          try {
            await io.writeFile(`${dir}/${path}`, await produce());
            written.push(path);
          } catch (err) {
            errors.push(`${path}: ${apiErrorMessage(err)}`);
          }
        };
        const selector = `${CLUSTER_LABEL}=${name}`;
        const pods = await api.listPods(namespace, `${selector},app.kubernetes.io/component=database`);
        const owned = <T extends { spec: { clusterName: string } }>(items: T[]) => items.filter((i) => i.spec.clusterName === name);
        const [backups, scheduled, databases] = await Promise.all([
          api.listBackups(namespace).catch(() => [] as FirebirdBackup[]),
          api.listScheduledBackups(namespace).catch(() => [] as FirebirdScheduledBackup[]),
          api.listDatabases(namespace).catch(() => [] as FirebirdDatabase[]),
        ]);
        await file('status.txt', async () => `${formatStatus(cluster, pods, backups, scheduled, io.now(), databases)}\n`);
        const operatorNamespace = (parsed.flags.get('operator-namespace') as string | undefined) ?? OPERATOR_NAMESPACE;
        await file('versions.txt', () => formatVersions(api, operatorNamespace, cluster, pods));
        await file('cluster.yaml', async () => dumpYaml(sanitize(cluster)));
        await file('statefulset.yaml', async () => dumpYaml(sanitize(await api.getStatefulSet(namespace, name))));
        await file('pods.yaml', async () => listYaml(pods));
        await file('services.yaml', async () => listYaml(await api.listServices(namespace, selector)));
        await file('pvcs.yaml', async () => listYaml(await api.listClaims(namespace, selector)));
        await file('backups.yaml', async () => listYaml(owned(backups)));
        await file('scheduled-backups.yaml', async () => listYaml(owned(scheduled)));
        await file('databases.yaml', async () => listYaml(owned(databases)));
        await file('events.txt', async () => formatEvents(await api.listEvents(namespace), name));
        if (withLogs) {
          await io.makeDir(`${dir}/logs`);
          for (const pod of pods) {
            const podName = pod.metadata?.name ?? '';
            for (const container of podContainers(pod)) {
              await file(`logs/${podName}-${container}.log`, () => api.readPodLog(namespace, podName, container));
            }
          }
          await file('operator.log', async () => {
            const operators = await api.listPods(operatorNamespace, OPERATOR_SELECTOR);
            if (operators.length === 0) throw new Error(`no operator pod in namespace ${operatorNamespace} (--operator-namespace)`);
            const parts: string[] = [];
            for (const op of operators) {
              const log = await api.readPodLog(operatorNamespace, op.metadata!.name!, op.spec?.containers?.[0]?.name ?? 'operator');
              parts.push(`# ${operatorNamespace}/${op.metadata!.name}\n${operatorLogLines(log, name, namespace)}`);
            }
            return parts.join('\n');
          });
        }
        if (errors.length > 0) await io.writeFile(`${dir}/errors.txt`, `${errors.join('\n')}\n`);
        io.out(
          `report of cluster ${name} written to ${dir}/ (${written.length} files${errors.length > 0 ? `; ${errors.length} could not be collected: see errors.txt` : ''})`,
        );
        return 0;
      }

      default:
        throw new UsageError(`unknown command ${command}\n\n${USAGE}`);
    }
  } catch (err) {
    if (err instanceof UsageError) {
      io.err(`error: ${err.message}`);
      return 2;
    }
    io.err(`error: ${apiErrorMessage(err)}`);
    return 1;
  }
}
