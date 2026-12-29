import { replicaSourceRefusal, volumeSnapshotRefusal } from './replication';
import { annotationWarnings } from './annotation-warnings';
import { awsClientPaths, awsClientRemoval, objectStoreOf } from './object-store';
import { segmentTlsRequired } from './segment-tls-default';
import { CoordinationV1Api, CoreV1Api, CustomObjectsApi, KubeConfig, V1Secret } from '@kubernetes/client-node';
import { API_GROUP, API_VERSION, FirebirdBackup, FirebirdCluster, FirebirdDatabase, FirebirdRestore, FirebirdRole, FirebirdUser, RESOURCE_PLURAL } from '../types';
import { databaseClusterError, validateDatabaseSpec } from './databases';
import { validateBackupSpec, validateClusterSpec, validateRestoreSpec, validateScheduledBackupSpec } from './validation';
import { validateUserSpec } from './users';
import { validateRoleSpec } from './roles';
import { desiredFencedInstances } from './fencing';
import { jobBackupType, pointInTimeSourceError, restoreTargetDatabase } from './backup';
import { volumeSnapshotRestoreMessage } from './volume-snapshot';
import { databaseName } from './resources';
import { AdmissionRequest, AdmissionVerdict, AdmissionValidator } from './webhook';
import { existingTargetMessage, restoreTargetExists, superuserPasswordFrom } from './restore-target';
import { ownsSecret, passwordSecretRef } from './user-password';
import { objectStoreOverrideFindings, objectStoreOverrideMessage, objectStoreOverridePolicy } from './object-store-overrides';

/**
 * What the admission webhook checks (webhook.ts):
 *
 * - every object: the operator's own validation of its spec (mostly mirrored by the CRDs'
 *   rules; a few checks exist only here, e.g. WireCrypt settings with tls.enabled);
 * - FirebirdRestore: what the operator refuses for good (status Failed) and that depends on other
 *   objects: a target that is the cluster database, a FirebirdBackup that does not exist or
 *   failed, a restoreType that does not match it, and a point-in-time source it cannot use; and,
 *   for a new restore, a target file that already exists on the primary (asked from its segment
 *   server; not refused when it does not answer in time);
 * - as warnings only (the objects may be created in any order, e.g. by one `kubectl apply` of a
 *   directory): a FirebirdCluster that does not exist (yet) or is hibernated, Secrets that do not
 *   exist (superuser, S3 credentials, a user's password and its key), a clone source that does
 *   not exist, a FirebirdBackup a restore waits for;
 * - a backup's, a schedule's or a restore's own object store off the cluster's stores, with
 *   Secrets not labelled for it (object-store-overrides.ts): a warning, refused with
 *   OBJECT_STORE_OVERRIDES=refuse.
 *
 * Updates are only checked when the spec changes: the operator's own updates (finalizers,
 * annotations) and deletions of objects that no longer validate are never held up.
 */

export interface AdmissionLookups {
  /** The object, or undefined when it does not exist */
  cluster(namespace: string, name: string): Promise<FirebirdCluster | undefined>;
  backup(namespace: string, name: string): Promise<FirebirdBackup | undefined>;
  /** The clusters of a namespace (a new replica cluster's source archive) */
  clusters?(namespace: string): Promise<FirebirdCluster[]>;
  secret(namespace: string, name: string): Promise<V1Secret | undefined>;
  /**
   * The primary (Lease holder) and whether the file `target` exists in its data directory, or
   * undefined when that cannot be told
   */
  restoreTarget?(cluster: FirebirdCluster, target: string): Promise<{ pod: string; exists: boolean } | undefined>;
}

/** The webhook answers within its 5s timeout: the segment server gets less than that */
const RESTORE_TARGET_TIMEOUT_MS = 1500;

const notFound = (err: unknown) => {
  const e = err as { code?: number; statusCode?: number; response?: { statusCode?: number } };
  return e?.code === 404 || e?.statusCode === 404 || e?.response?.statusCode === 404;
};

/** Lookups through the API server */
export function apiLookups(kubeConfig: KubeConfig): AdmissionLookups {
  const custom = kubeConfig.makeApiClient(CustomObjectsApi);
  const core = kubeConfig.makeApiClient(CoreV1Api);
  const get = async <T>(read: () => Promise<unknown>): Promise<T | undefined> => {
    try {
      return (await read()) as T;
    } catch (err) {
      if (notFound(err)) return undefined;
      throw err;
    }
  };
  const coordination = kubeConfig.makeApiClient(CoordinationV1Api);
  return {
    restoreTarget: async (cluster, target) => {
      const { name, namespace = 'default' } = cluster.metadata;
      const lease = await get<{ spec?: { holderIdentity?: string } }>(() => coordination.readNamespacedLease({ name: `${name}-lease`, namespace }));
      const pod = lease?.spec?.holderIdentity || `${name}-0`;
      const secretName = cluster.spec.superuserSecret?.name;
      const secret = secretName ? await get<V1Secret>(() => core.readNamespacedSecret({ namespace, name: secretName })) : undefined;
      const exists = await restoreTargetExists(cluster, pod, superuserPasswordFrom(cluster, secret), target, undefined, RESTORE_TARGET_TIMEOUT_MS);
      return exists === undefined ? undefined : { pod, exists };
    },
    cluster: (namespace, name) =>
      get(() => custom.getNamespacedCustomObject({ group: API_GROUP, version: API_VERSION, namespace, plural: RESOURCE_PLURAL, name })),
    backup: (namespace, name) =>
      get(() => custom.getNamespacedCustomObject({ group: API_GROUP, version: API_VERSION, namespace, plural: 'firebirdbackups', name })),
    clusters: async (namespace) =>
      ((await custom.listNamespacedCustomObject({ group: API_GROUP, version: API_VERSION, namespace, plural: RESOURCE_PLURAL })) as { items?: FirebirdCluster[] }).items ?? [],
    secret: (namespace, name) => get(() => core.readNamespacedSecret({ namespace, name })),
  };
}

/** Names of the Secrets an object's spec refers to with secretRef (S3 credentials), anywhere in it */
export function secretRefNames(spec: unknown): string[] {
  const names = new Set<string>();
  const walk = (value: unknown) => {
    if (Array.isArray(value)) value.forEach(walk);
    else if (value && typeof value === 'object') {
      for (const [key, child] of Object.entries(value)) {
        const ref = child as { name?: unknown };
        if (key === 'secretRef' && typeof ref?.name === 'string' && ref.name !== '') names.add(ref.name);
        else walk(child);
      }
    }
  };
  walk(spec);
  return [...names].sort();
}

function message(err: unknown): string {
  return (err as Error).message ?? String(err);
}

/**
 * A warning for a cluster of several instances that replicates asynchronously (CloudNativePG
 * #11148): what a replica had not received when the primary failed is lost on failover. Given on a
 * create, and when the instances or the replication settings change; a replica cluster aside.
 */
export function asynchronousReplicationWarning(cluster: FirebirdCluster, before?: FirebirdCluster['spec']): string | undefined {
  const { instances, replication, replica } = cluster.spec;
  if (instances < 2 || !replication?.enabled || replication.mode === 'sync' || replica?.enabled) return undefined;
  if (before && before.instances === instances && JSON.stringify(before.replication) === JSON.stringify(replication)) return undefined;
  return (
    `spec.replication: asynchronous replication across ${instances} instances: transactions the replicas had not ` +
    'received when the primary fails are lost on failover; set replication.mode: sync for no loss (README, "Synchronous Replication")'
  );
}

export function createAdmissionValidator(lookups: AdmissionLookups): AdmissionValidator {
  return async (request: AdmissionRequest): Promise<AdmissionVerdict> => {
    const object = request.object as { metadata?: { name?: string; namespace?: string; deletionTimestamp?: string }; spec?: unknown } | undefined;
    if (!object || (request.operation !== 'CREATE' && request.operation !== 'UPDATE')) return {};
    if (object.metadata?.deletionTimestamp) return {};
    const old = request.oldObject as { spec?: unknown; metadata?: { annotations?: Record<string, string> } } | undefined;
    const kind = request.kind.kind;
    const specChanged = request.operation === 'CREATE' || JSON.stringify(old?.spec) !== JSON.stringify(object.spec);
    const namespace = object.metadata?.namespace ?? request.namespace ?? 'default';
    // annotation values the operator would ignore, set or changed by this request (CloudNativePG #11968)
    const warnings: string[] = annotationWarnings(
      kind,
      (object.metadata as { annotations?: Record<string, string> } | undefined)?.annotations,
      request.operation === 'CREATE' ? undefined : old?.metadata?.annotations,
    );
    const onlyWarnings = (): AdmissionVerdict => (warnings.length ? { warnings } : {});

    // the fenced-instances annotation is checked whenever it changes too
    if (kind === 'FirebirdCluster' && !specChanged) {
      const annotations = (object.metadata as { annotations?: Record<string, string> })?.annotations ?? {};
      if (JSON.stringify(annotations) === JSON.stringify(old?.metadata?.annotations ?? {})) return {};
      try {
        desiredFencedInstances(object as FirebirdCluster);
      } catch (err) {
        return { denied: message(err) };
      }
      return onlyWarnings();
    }
    if (!specChanged) return onlyWarnings();
    // the aws CLI is gone: what still names it is refused on a create or change (a stored
    // resource keeps running on the agent, with a Warning event on its cluster)
    const removed = awsClientRemoval(awsClientPaths(object.spec));
    if (removed) return { denied: removed };

    const secretWarnings = async (names: string[]) => {
      for (const name of names) {
        if (!(await lookups.secret(namespace, name))) warnings.push(`Secret ${name} does not exist (yet) in namespace ${namespace}`);
      }
    };
    // a store of the resource's own off the cluster's: warned about, or refused (OBJECT_STORE_OVERRIDES)
    const overrideRefusal = async (spec: unknown, cluster: FirebirdCluster | undefined): Promise<string | undefined> => {
      if (!cluster) return undefined;
      const findings = await objectStoreOverrideFindings(spec, cluster, (name) => lookups.secret(namespace, name));
      if (!findings.length) return undefined;
      const policy = objectStoreOverridePolicy();
      const text = objectStoreOverrideMessage(findings, policy);
      if (policy === 'refuse') return text;
      warnings.push(text);
      return undefined;
    };
    const clusterOf = async (clusterName: string): Promise<FirebirdCluster | undefined> => {
      const cluster = await lookups.cluster(namespace, clusterName);
      if (!cluster) warnings.push(`FirebirdCluster ${clusterName} does not exist (yet) in namespace ${namespace}`);
      else if (cluster.spec?.hibernated) warnings.push(`FirebirdCluster ${clusterName} is hibernated: this waits until it resumes`);
      return cluster;
    };

    try {
      switch (kind) {
        case 'FirebirdCluster': {
          const cluster = object as FirebirdCluster;
          // the stored status (the declarative databases it replicates), whatever the request carries
          const stored = (request.oldObject as FirebirdCluster | undefined)?.status;
          validateClusterSpec(stored ? { ...cluster, status: { ...(cluster.status ?? {}), replicatedDatabases: stored.replicatedDatabases } } : cluster);
          if (cluster.spec.replica?.enabled && request.operation === 'CREATE' && lookups.clusters) {
            const refusal = replicaSourceRefusal(cluster, await lookups.clusters(namespace));
            if (refusal) return { denied: refusal, warnings };
          }
          desiredFencedInstances(cluster);
          const superuser = cluster.spec.superuserSecret?.name;
          const clone = cluster.spec.bootstrap?.clone;
          await secretWarnings(
            [...new Set([...(superuser ? [superuser] : []), ...(clone?.superuserSecret?.name ? [clone.superuserSecret.name] : []), ...secretRefNames(cluster.spec)])].sort(),
          );
          if (segmentTlsRequired() && cluster.spec.segmentTLS?.enabled === false) {
            // an existing plain cluster may still be updated; only creating one, or turning
            // segment TLS off, is refused
            const before = (old?.spec as FirebirdCluster['spec'] | undefined)?.segmentTLS?.enabled;
            if (request.operation === 'CREATE' || before !== false) {
              return {
                denied: 'spec.segmentTLS.enabled: false is refused: this operator requires segment TLS (SEGMENT_TLS_REQUIRED); leave it unset or set it to true',
                warnings,
              };
            }
          }
          const asyncWarning = asynchronousReplicationWarning(cluster, old?.spec as FirebirdCluster['spec'] | undefined);
          if (asyncWarning) warnings.push(asyncWarning);
          if (clone && request.operation === 'CREATE') {
            const sourceNamespace = clone.namespace ?? namespace;
            if (!(await lookups.cluster(sourceNamespace, clone.sourceCluster))) {
              warnings.push(`clone source FirebirdCluster ${clone.sourceCluster} does not exist in namespace ${sourceNamespace}`);
            }
          }
          break;
        }
        case 'FirebirdBackup': {
          const backup = object as FirebirdBackup;
          validateBackupSpec(backup);
          const target = await clusterOf(backup.spec.clusterName);
          const snapshotRefusal = backup.spec.type === 'volumeSnapshot' && target ? volumeSnapshotRefusal(target) : undefined;
          if (snapshotRefusal) return { denied: snapshotRefusal, warnings };
          await secretWarnings(secretRefNames(backup.spec));
          const backupOverride = await overrideRefusal(backup.spec, target);
          if (backupOverride) return { denied: backupOverride, warnings };
          break;
        }
        case 'FirebirdScheduledBackup': {
          const scheduled = object as { spec: { clusterName: string } } & Parameters<typeof validateScheduledBackupSpec>[0];
          validateScheduledBackupSpec(scheduled);
          const scheduledTarget = await clusterOf(scheduled.spec.clusterName);
          const scheduledRefusal =
            (scheduled.spec as { type?: string }).type === 'volumeSnapshot' && scheduledTarget ? volumeSnapshotRefusal(scheduledTarget) : undefined;
          if (scheduledRefusal) return { denied: scheduledRefusal, warnings };
          await secretWarnings(secretRefNames(scheduled.spec));
          const scheduledOverride = await overrideRefusal(scheduled.spec, scheduledTarget);
          if (scheduledOverride) return { denied: scheduledOverride, warnings };
          break;
        }
        case 'FirebirdRestore': {
          const restore = object as FirebirdRestore;
          validateRestoreSpec(restore);
          await secretWarnings(secretRefNames(restore.spec));
          const denied = await restoreRefusal(restore, namespace, lookups, clusterOf, warnings, request.operation === 'CREATE');
          if (denied) return { denied, warnings };
          const restoreOverride = await overrideRefusal(restore.spec, await lookups.cluster(namespace, restore.spec.clusterName));
          if (restoreOverride) return { denied: restoreOverride, warnings };
          break;
        }
        case 'FirebirdUser': {
          const user = object as FirebirdUser;
          validateUserSpec(user);
          await clusterOf(user.spec.clusterName);
          const ref = passwordSecretRef(user);
          const secret = await lookups.secret(namespace, ref.name);
          if (user.spec.password) {
            // generated: a Secret of that name the user does not own is never overwritten
            if (secret && !ownsSecret(user, secret)) {
              warnings.push(`Secret ${ref.name} exists and is not owned by this FirebirdUser: no password is generated into it (set password.secretName)`);
            }
          } else if (!secret) warnings.push(`Secret ${ref.name} does not exist (yet) in namespace ${namespace}`);
          else if (!secret.data?.[ref.key] && !secret.stringData?.[ref.key]) warnings.push(`Secret ${ref.name} has no key "${ref.key}"`);
          break;
        }
        case 'FirebirdRole': {
          const role = object as FirebirdRole;
          validateRoleSpec(role);
          await clusterOf(role.spec.clusterName);
          break;
        }
        case 'FirebirdDatabase': {
          const database = object as FirebirdDatabase;
          validateDatabaseSpec(database);
          const cluster = await clusterOf(database.spec.clusterName);
          // a conflict with another FirebirdDatabase is left to the controller (it lists them)
          const denied = cluster ? databaseClusterError(database, cluster, []) : undefined;
          if (denied) return { denied, warnings };
          break;
        }
        default:
          return {};
      }
    } catch (err) {
      if ((err as Error).name === 'ValidationError') return { denied: message(err), warnings };
      throw err;
    }
    return warnings.length ? { warnings } : {};
  };
}

/** The reason the operator would refuse a restore for good, from the objects it refers to */
async function restoreRefusal(
  restore: FirebirdRestore,
  namespace: string,
  lookups: AdmissionLookups,
  clusterOf: (name: string) => Promise<FirebirdCluster | undefined>,
  warnings: string[],
  created: boolean,
): Promise<string | undefined> {
  const spec = restore.spec;
  const cluster = await clusterOf(spec.clusterName);
  const target = restoreTargetDatabase(restore);
  if (cluster && target === databaseName(cluster)) {
    return `targetDatabase ${target} is the cluster database; restores create a new database file (bootstrap a new cluster from the backup to replace a database)`;
  }
  let source: Parameters<typeof pointInTimeSourceError>[2] | undefined;
  if (spec.backupName) {
    const backup = await lookups.backup(namespace, spec.backupName);
    if (!backup) return `FirebirdBackup ${spec.backupName} not found in namespace ${namespace}`;
    if (backup.status?.phase === 'Failed') return `FirebirdBackup ${spec.backupName} failed`;
    if (backup.spec.type === 'volumeSnapshot') return volumeSnapshotRestoreMessage(spec.backupName);
    const type = jobBackupType(backup.spec.type);
    if (spec.restoreType && spec.restoreType !== type) {
      return `restoreType ${spec.restoreType} does not match the ${type} backup ${spec.backupName}`;
    }
    if (backup.status?.phase !== 'Completed' || !backup.status.backupFileName) {
      warnings.push(`FirebirdBackup ${spec.backupName} has not completed yet: the restore waits for it`);
      // its file name is known once it completes: a placeholder, so only the type is checked
      source = { type, path: 'pending.nbk', s3: objectStoreOf(backup.spec) };
    } else {
      source = { type, path: backup.status.backupFileName, s3: objectStoreOf(backup.spec) };
    }
  } else {
    source = { type: spec.restoreType ?? 'logical', path: spec.backupPath ?? '', incrementalPaths: spec.incrementalBackupPaths, s3: objectStoreOf(spec) };
  }
  if (!cluster) return undefined;
  const sourceError = pointInTimeSourceError(restore, cluster, source);
  if (sourceError) return sourceError;
  // only a new restore: once it ran, its target exists
  if (created && !cluster.spec.hibernated && lookups.restoreTarget) {
    const found = await lookups.restoreTarget(cluster, target);
    if (found?.exists) return existingTargetMessage(target, found.pod);
  }
  return undefined;
}
