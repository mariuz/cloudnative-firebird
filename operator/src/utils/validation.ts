import { tempVolumeErrors } from './temp-volume';
import {
  journalArchiveOf,
  ObjectStoreFields,
  objectStoreFieldsSet,
  objectStoreOf,
  pointInTimeJournalOf,
  sameObjectStoreLocation,
  storeKind,
} from './object-store';
import { customQueriesErrors } from './custom-queries';
import { extraConfigErrors } from './pod-settings';
import { initSqlRefsErrors } from './init-sql';
import { lifecycleErrors } from './lifecycle';
import { managedServicesErrors } from './managed-services';
import { imageCatalogRefErrors } from './image-catalog';
import { replicaClusterErrors } from './replica-cluster';
import { replicaClusterRefusal } from './replication';
import { agentErrors } from './agent';
import { parseCron } from './cron';
import { volumeSnapshotRecoveryErrors, volumeSnapshotSpecErrors } from './volume-snapshot';
import { API_GROUP, FirebirdCluster, FirebirdBackup, FirebirdRestore, PointInTimeRecovery, S3BackupConfiguration } from '../types';
import { parseQuantity } from './storage';

export class ValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}

/**
 * Validates the specification of a FirebirdCluster resource.
 * Throws a ValidationError if any quantitative boundaries or required fields are violated.
 */
export function validateClusterSpec(cluster: FirebirdCluster): void {
  const spec = cluster.spec;

  if (!spec) {
    throw new ValidationError('FirebirdCluster spec is required');
  }

  const agentProblems = agentErrors(cluster);
  if (agentProblems.length > 0) throw new ValidationError(agentProblems.join('; '));
  // a cluster replicating declarative databases does not become a replica cluster (said before
  // what else a replica cluster would need)
  const replicaRefusal = replicaClusterRefusal(cluster);
  if (replicaRefusal) throw new ValidationError(replicaRefusal);
  if (cluster.spec?.replica) {
    const r = cluster.spec.replica;
    validateObjectStores('spec.replica', { s3: r.journalS3, azureBlob: r.journalAzureBlob, gcs: r.journalGCS }, POINT_IN_TIME_FIELDS);
  }
  const replicaErrors = replicaClusterErrors(cluster);
  if (replicaErrors.length > 0) throw new ValidationError(replicaErrors.join('; '));
  const catalogErrors = imageCatalogRefErrors(cluster);
  if (catalogErrors.length > 0) throw new ValidationError(catalogErrors.join('; '));
  const serviceErrors = managedServicesErrors(cluster);
  if (serviceErrors.length > 0) throw new ValidationError(serviceErrors.join('; '));

  const antiAffinity = spec.podAntiAffinity;
  if (antiAffinity?.type !== undefined && !['preferred', 'required'].includes(antiAffinity.type)) {
    throw new ValidationError(`Invalid podAntiAffinity.type "${antiAffinity.type}": preferred or required`);
  }
  if (antiAffinity?.topologyKey !== undefined && antiAffinity.topologyKey.trim() === '') {
    throw new ValidationError('podAntiAffinity.topologyKey must not be empty');
  }

  const managedSettings = Object.keys(spec.config?.settings ?? {}).filter((k) => k.toLowerCase() === 'securitydatabase');
  if (managedSettings.length > 0) {
    throw new ValidationError(
      'config.settings.SecurityDatabase is managed by the operator (the security database is kept on the instance volume)',
    );
  }

  if (
    typeof spec.instances !== 'number' ||
    !Number.isInteger(spec.instances) ||
    spec.instances < 1 ||
    spec.instances > 10
  ) {
    throw new ValidationError(
      `Invalid instances value: ${spec.instances}. Must be an integer between 1 and 10.`,
    );
  }

  if (!spec.storage || !spec.storage.size || spec.storage.size.trim() === '') {
    throw new ValidationError('Storage size is required (e.g. "1Gi")');
  }

  const storageBytes = parseQuantity(spec.storage.size);
  if (storageBytes === null || storageBytes <= 0) {
    throw new ValidationError(
      `Invalid storage size: "${spec.storage.size}". Must be a positive Kubernetes quantity (e.g. "10Gi").`,
    );
  }

  // Interpolated into file paths and maintenance shell commands
  if (spec.databaseName !== undefined && !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(spec.databaseName)) {
    throw new ValidationError(
      `Invalid databaseName: "${spec.databaseName}". Use a plain file name (letters, digits, ".", "_", "-").`,
    );
  }

  if (
    spec.superuserSecret &&
    (!spec.superuserSecret.name || spec.superuserSecret.name.trim() === '')
  ) {
    throw new ValidationError('superuserSecret name cannot be empty');
  }

  if (spec.serviceAccountName !== undefined && !/^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$/.test(spec.serviceAccountName)) {
    throw new ValidationError(`Invalid serviceAccountName: "${spec.serviceAccountName}". Must be a DNS subdomain name.`);
  }

  validatePodSettings(spec);
  const lifecycle = [...lifecycleErrors(spec), ...initSqlRefsErrors(cluster), ...extraConfigErrors(spec), ...tempVolumeErrors(spec), ...customQueriesErrors(spec), ...sweepErrors(spec)];
  if (lifecycle.length > 0) throw new ValidationError(lifecycle.join('; '));

  if (
    spec.serviceType &&
    !['ClusterIP', 'NodePort', 'LoadBalancer'].includes(spec.serviceType)
  ) {
    throw new ValidationError(
      `Invalid serviceType: ${spec.serviceType}. Must be ClusterIP, NodePort, or LoadBalancer.`,
    );
  }

  if (spec.primaryUpdateStrategy && !['unsupervised', 'supervised'].includes(spec.primaryUpdateStrategy)) {
    throw new ValidationError(
      `Invalid primaryUpdateStrategy: ${spec.primaryUpdateStrategy}. Must be unsupervised or supervised.`,
    );
  }
  if (spec.primaryUpdateMethod && !['restart', 'switchover'].includes(spec.primaryUpdateMethod)) {
    throw new ValidationError(`Invalid primaryUpdateMethod: ${spec.primaryUpdateMethod}. Must be restart or switchover.`);
  }

  if (spec.replication?.enabled) {
    if (spec.replication.mode && !['sync', 'async'].includes(spec.replication.mode)) {
      throw new ValidationError(
        `Invalid replication mode: ${spec.replication.mode}. Must be 'sync' or 'async'.`,
      );
    }
    if (spec.replication.mode === 'sync' && spec.instances < 2) {
      throw new ValidationError("Replication mode 'sync' needs at least 2 instances (a primary and a standby).");
    }
    const sync = spec.replication.synchronous;
    if (sync?.number !== undefined) {
      if (!Number.isInteger(sync.number) || sync.number < 1) {
        throw new ValidationError('Replication synchronous.number must be a positive integer.');
      }
      if (spec.replication.mode === 'sync' && sync.number > spec.instances - 1) {
        throw new ValidationError(
          `Replication synchronous.number (${sync.number}) needs at least ${sync.number + 1} instances (a primary and the standbys).`,
        );
      }
    }
    if (sync?.dataDurability !== undefined && !['required', 'preferred'].includes(sync.dataDurability)) {
      throw new ValidationError(
        `Invalid replication synchronous.dataDurability: ${sync.dataDurability}. Must be required or preferred.`,
      );
    }
    if (sync?.replaceUnavailable !== undefined) {
      if (typeof sync.replaceUnavailable !== 'boolean') {
        throw new ValidationError('Replication synchronous.replaceUnavailable must be true or false.');
      }
      const standbys = sync.number ?? 1;
      if (sync.replaceUnavailable && spec.replication.mode === 'sync' && spec.instances < standbys + 2) {
        throw new ValidationError(
          `Replication synchronous.replaceUnavailable needs at least ${standbys + 2} instances ` +
            `(a primary, synchronous.number standbys and a replica to take an unavailable standby's place).`,
        );
      }
    }
    if (sync?.failoverQuorum !== undefined && typeof sync.failoverQuorum !== 'boolean') {
      throw new ValidationError('Replication synchronous.failoverQuorum must be true or false.');
    }
    if (sync?.podFailureDomainKeys !== undefined && sync.nodeFailureDomainKeys !== undefined) {
      throw new ValidationError('Replication synchronous: set at most one of podFailureDomainKeys and nodeFailureDomainKeys.');
    }
    for (const field of ['podFailureDomainKeys', 'nodeFailureDomainKeys'] as const) {
      const keys = sync?.[field];
      if (keys === undefined) continue;
      // a label key: an optional DNS prefix and a name of up to 63 characters
      const labelKey = /^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*\/)?[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$/;
      if (!Array.isArray(keys) || keys.length === 0 || keys.some((k) => typeof k !== 'string' || !labelKey.test(k))) {
        throw new ValidationError(`Replication synchronous.${field} must list label keys (e.g. topology.kubernetes.io/zone).`);
      }
    }
    if (sync?.rebalance !== undefined) {
      if (sync.podFailureDomainKeys === undefined && sync.nodeFailureDomainKeys === undefined) {
        throw new ValidationError('Replication synchronous.rebalance needs podFailureDomainKeys or nodeFailureDomainKeys.');
      }
      if (typeof sync.rebalance?.schedule !== 'string' || sync.rebalance.schedule.trim() === '') {
        throw new ValidationError('Replication synchronous.rebalance.schedule is required.');
      }
      try {
        parseCron(sync.rebalance.schedule);
      } catch (err) {
        throw new ValidationError(`Invalid replication synchronous.rebalance.schedule: ${(err as Error).message}`);
      }
      const minutes = sync.rebalance.windowMinutes;
      if (minutes !== undefined && (!Number.isInteger(minutes) || minutes < 1 || minutes > 1440)) {
        throw new ValidationError(`Invalid replication synchronous.rebalance.windowMinutes: ${minutes}. Must be 1 to 1440.`);
      }
    }
    if (sync?.standbyUnavailableSeconds !== undefined && (!Number.isInteger(sync.standbyUnavailableSeconds) || sync.standbyUnavailableSeconds < 1)) {
      throw new ValidationError(
        `Invalid replication synchronous.standbyUnavailableSeconds: ${sync.standbyUnavailableSeconds}. Must be a positive integer.`,
      );
    }
    // Must live on the instance volume (shared with the replication sidecars) and is written
    // into replication.conf and shell environment
    if (
      spec.replication.journalDirectory !== undefined &&
      !/^\/var\/lib\/firebird\/data\/[A-Za-z0-9._/-]+$/.test(spec.replication.journalDirectory)
    ) {
      throw new ValidationError(
        `Invalid replication journalDirectory: "${spec.replication.journalDirectory}". ` +
          'It must be a path below /var/lib/firebird/data.',
      );
    }
    for (const [field, value] of [
      ['archiveTimeoutSeconds', spec.replication.archiveTimeoutSeconds],
      ['segmentRetentionHours', spec.replication.segmentRetentionHours],
      ['maxSegmentRetentionHours', spec.replication.maxSegmentRetentionHours],
      ['failover.delaySeconds', spec.replication.failover?.delaySeconds],
    ] as const) {
      if (value !== undefined && (!Number.isInteger(value) || value < 1)) {
        throw new ValidationError(`Invalid replication ${field}: ${value}. Must be a positive integer.`);
      }
    }
    const isolationTimeout = spec.replication.failover?.isolationCheck?.timeoutSeconds;
    if (
      isolationTimeout !== undefined &&
      (!Number.isInteger(isolationTimeout) || isolationTimeout < 5 || isolationTimeout > 3600)
    ) {
      throw new ValidationError(
        `Invalid replication failover.isolationCheck.timeoutSeconds: ${isolationTimeout}. Must be an integer from 5 to 3600.`,
      );
    }
    const contactTimeout = spec.replication.failover?.isolationCheck?.contactTimeoutSeconds;
    if (
      contactTimeout !== undefined &&
      (!Number.isInteger(contactTimeout) || contactTimeout < 45 || contactTimeout > 3600)
    ) {
      // at least 45: the operator reaches the primary at least every reconcile (30s resync)
      throw new ValidationError(
        `Invalid replication failover.isolationCheck.contactTimeoutSeconds: ${contactTimeout}. Must be an integer from 45 to 3600.`,
      );
    }
    const leaseDuration = spec.replication.failover?.primaryLease?.durationSeconds;
    if (leaseDuration !== undefined && (!Number.isInteger(leaseDuration) || leaseDuration < 5 || leaseDuration > 120)) {
      throw new ValidationError(
        `Invalid replication failover.primaryLease.durationSeconds: ${leaseDuration}. Must be an integer from 5 to 120.`,
      );
    }
    const routing = spec.replication.readOnlyRouting;
    if (
      routing?.maxLagSeconds !== undefined &&
      (typeof routing.maxLagSeconds !== 'number' ||
        !Number.isFinite(routing.maxLagSeconds) ||
        routing.maxLagSeconds < 0)
    ) {
      throw new ValidationError(
        `Invalid readOnlyRouting maxLagSeconds: ${routing.maxLagSeconds}. Must be a non-negative number.`,
      );
    }
    validateObjectStores('spec.replication', {
      s3: spec.replication.journalArchiveS3,
      azureBlob: spec.replication.journalArchiveAzureBlob,
      gcs: spec.replication.journalArchiveGCS,
    }, JOURNAL_ARCHIVE_FIELDS);
    if (spec.replication.journalArchiveS3) {
      if (!spec.replication.journalArchiveS3.bucket || spec.replication.journalArchiveS3.bucket.trim() === '') {
        throw new ValidationError('Replication journalArchiveS3 bucket name is required');
      }
      if (spec.replication.journalArchiveS3.secretRef && (!spec.replication.journalArchiveS3.secretRef.name || spec.replication.journalArchiveS3.secretRef.name.trim() === '')) {
        throw new ValidationError('Replication journalArchiveS3 secretRef name is required');
      }
      validateS3Encryption('spec.replication.journalArchiveS3', spec.replication.journalArchiveS3);
    }
  }

  if (spec.bootstrap?.clone && spec.bootstrap.recovery) {
    throw new ValidationError('Bootstrap recovery and clone are mutually exclusive');
  }

  if (spec.bootstrap?.clone) {
    if (!spec.bootstrap.clone.sourceCluster || spec.bootstrap.clone.sourceCluster.trim() === '') {
      throw new ValidationError('Bootstrap clone sourceCluster is required');
    }
    if (cluster.metadata?.name && spec.bootstrap.clone.sourceCluster === cluster.metadata.name) {
      throw new ValidationError('Bootstrap clone sourceCluster cannot be the cluster itself');
    }
  }

  if (spec.bootstrap?.recovery?.volumeSnapshot) {
    const errors = volumeSnapshotRecoveryErrors(cluster);
    if (errors.length > 0) throw new ValidationError(errors.join('; '));
    if (spec.instances > 1 && !spec.replication?.enabled) {
      throw new ValidationError(
        'bootstrap.recovery.volumeSnapshot with more than one instance needs replication: only the first instance is restored',
      );
    }
  } else if (spec.bootstrap?.recovery) {
    const { sourcePath, s3 } = spec.bootstrap.recovery;
    validateObjectStores('spec.bootstrap.recovery', spec.bootstrap.recovery);
    const store = objectStoreOf(spec.bootstrap.recovery);
    if ((!sourcePath || sourcePath.trim() === '') && !store) {
      throw new ValidationError('Bootstrap recovery requires either sourcePath or s3 configuration');
    }
    if (s3) {
      if (!s3.bucket || s3.bucket.trim() === '') {
        throw new ValidationError('Bootstrap recovery S3 bucket is required');
      }
      if (s3.secretRef && (!s3.secretRef.name || s3.secretRef.name.trim() === '')) {
        throw new ValidationError('Bootstrap recovery S3 secretRef name is required');
      }
      validateS3Encryption('spec.bootstrap.recovery.s3', s3);
    }
    const { pointInTime, incrementalPaths } = spec.bootstrap.recovery;
    if (incrementalPaths?.length && !pointInTime) {
      throw new ValidationError('bootstrap.recovery.incrementalPaths applies to point-in-time recovery only');
    }
    if (pointInTime) {
      if (!store || !sourcePath) {
        throw new ValidationError('bootstrap.recovery.pointInTime needs s3 and sourcePath (an nbackup level 0 object key)');
      }
      const journal = pointInTimeJournalOf(pointInTime);
      if (!journal) {
        throw new ValidationError(
          'bootstrap.recovery.pointInTime.journalS3 is required (the source cluster\'s journal archive; or journalAzureBlob, journalGCS)',
        );
      }
      validatePointInTime('bootstrap.recovery.pointInTime', pointInTime);
      const own = journalArchiveOf({ spec } as FirebirdCluster);
      if (own && sameJournalArchive(own, journal)) {
        throw new ValidationError(
          'bootstrap.recovery.pointInTime.journalS3 is this cluster\'s own replication.journalArchiveS3: ' +
            'the recovered cluster would archive its segments over the ones it recovers from',
        );
      }
      if (spec.instances > 1 && !spec.replication?.enabled) {
        throw new ValidationError(
          'bootstrap.recovery.pointInTime with more than one instance needs replication: only the first instance is recovered',
        );
      }
    }
  }

  if (spec.backup?.enabled) {
    if (spec.backup.type && !['logical', 'physical'].includes(spec.backup.type)) {
      throw new ValidationError(
        `Invalid backup type: ${spec.backup.type}. Must be 'logical' or 'physical'.`,
      );
    }
    if (
      spec.backup.level !== undefined &&
      ![0, 1, 2].includes(spec.backup.level)
    ) {
      throw new ValidationError(
        `Invalid physical backup level: ${spec.backup.level}. Must be 0, 1, or 2.`,
      );
    }
    if (spec.backup.schedule) {
      const parts = spec.backup.schedule.trim().split(/\s+/);
      if (parts.length !== 5) {
        throw new ValidationError(
          `Invalid backup schedule cron expression: "${spec.backup.schedule}". Standard 5-field cron expression required.`,
        );
      }
    }
    validateObjectStores('spec.backup', spec.backup);
    if (spec.backup.s3) {
      if (!spec.backup.s3.bucket || spec.backup.s3.bucket.trim() === '') {
        throw new ValidationError('S3 backup bucket name is required');
      }
      if (spec.backup.s3.secretRef && (!spec.backup.s3.secretRef.name || spec.backup.s3.secretRef.name.trim() === '')) {
        throw new ValidationError('S3 backup secretRef name is required');
      }
      validateS3Encryption('spec.backup.s3', spec.backup.s3);
    }
    validateBackupDestination('spec.backup', spec.backup.type, spec.backup.verify);
    validateRetention('spec.backup', spec.backup.retentionPolicy);
    validateTarget('spec.backup', spec.backup.target);
  }

  if (spec.monitoring?.exporter?.enabled) {
    if (spec.monitoring.exporter.port !== undefined) {
      if (
        !Number.isInteger(spec.monitoring.exporter.port) ||
        spec.monitoring.exporter.port < 1024 ||
        spec.monitoring.exporter.port > 65535
      ) {
        throw new ValidationError(
          `Invalid exporter port: ${spec.monitoring.exporter.port}. Must be an integer between 1024 and 65535.`,
        );
      }
    }
  }

  if (spec.tls?.issuerRef && (!spec.tls.issuerRef.name || spec.tls.issuerRef.name.trim() === '')) {
    throw new ValidationError('TLS issuerRef name cannot be empty');
  }
  if (spec.tls?.enabled) {
    // tls.enabled is strict wire encryption: settings that weaken it contradict it
    const settings = spec.config?.settings ?? {};
    const wireCrypt = settings['WireCrypt'];
    if (wireCrypt !== undefined && wireCrypt.trim().toLowerCase() !== 'required') {
      throw new ValidationError(`tls.enabled requires WireCrypt = Required, but config.settings sets WireCrypt = ${wireCrypt}`);
    }
    const plugins = settings['WireCryptPlugin'];
    if (plugins !== undefined && plugins.split(',').some((p) => !['chacha', 'chacha64'].includes(p.trim().toLowerCase()))) {
      throw new ValidationError(`tls.enabled allows only the ChaCha64 and ChaCha wire encryption plugins, but config.settings sets WireCryptPlugin = ${plugins}`);
    }
  }

  if (spec.autoSweep?.enabled && spec.autoSweep.schedule) {
    const parts = spec.autoSweep.schedule.trim().split(/\s+/);
    if (parts.length !== 5) {
      throw new ValidationError(
        `Invalid autoSweep schedule cron expression: "${spec.autoSweep.schedule}". Standard 5-field cron expression required.`,
      );
    }
  }

  if (spec.diagnostics?.enabled && spec.diagnostics.schedule && spec.diagnostics.schedule.trim().split(/\s+/).length !== 5) {
    throw new ValidationError(
      `Invalid diagnostics schedule cron expression: "${spec.diagnostics.schedule}". Standard 5-field cron expression required.`,
    );
  }
}

/**
 * Physical (nbackup) backups are taken by the primary's server into its own data directory, so
 * they cannot be streamed to a Job for upload.
 */
const DNS_SUBDOMAIN = /^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$/;
const QUALIFIED_NAME = /^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$/;
const LABEL_VALUE = /^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$/;

/** A label or annotation key: an optional DNS subdomain prefix and a name of at most 63 characters */
export function validMetadataKey(key: string): boolean {
  const slash = key.lastIndexOf('/');
  const prefix = slash >= 0 ? key.slice(0, slash) : undefined;
  const name = slash >= 0 ? key.slice(slash + 1) : key;
  if (prefix !== undefined && (prefix.length > 253 || !DNS_SUBDOMAIN.test(prefix))) return false;
  return name.length <= 63 && QUALIFIED_NAME.test(name);
}

/** Label keys the operator sets on its resources, which inheritedMetadata may not name */
export const RESERVED_METADATA_KEYS = ['app.kubernetes.io/name', 'app.kubernetes.io/component', 'app.kubernetes.io/managed-by'];

/** Whether inheritedMetadata may not name the key: the operator's own labels and its API group's keys */
export function reservedMetadataKey(key: string): boolean {
  return RESERVED_METADATA_KEYS.includes(key) || key.startsWith(`${API_GROUP}/`);
}

/** priorityClassName, schedulerName, imagePullPolicy, imagePullSecrets and inheritedMetadata */
function validatePodSettings(spec: FirebirdCluster['spec']): void {
  if (spec.priorityClassName !== undefined && (spec.priorityClassName.length > 253 || !DNS_SUBDOMAIN.test(spec.priorityClassName))) {
    throw new ValidationError(`Invalid priorityClassName: "${spec.priorityClassName}". Must be a DNS subdomain name.`);
  }
  if (spec.schedulerName !== undefined && spec.schedulerName.trim() === '') {
    throw new ValidationError('schedulerName cannot be empty');
  }
  if (spec.imagePullPolicy !== undefined && !['Always', 'IfNotPresent', 'Never'].includes(spec.imagePullPolicy)) {
    throw new ValidationError(`Invalid imagePullPolicy: ${spec.imagePullPolicy}. Must be Always, IfNotPresent or Never.`);
  }
  for (const secret of spec.imagePullSecrets ?? []) {
    if (!secret?.name || secret.name.length > 253 || !DNS_SUBDOMAIN.test(secret.name)) {
      throw new ValidationError(`Invalid imagePullSecrets name: "${secret?.name ?? ''}". Must be a DNS subdomain name.`);
    }
  }
  for (const [key, value] of Object.entries(spec.inheritedMetadata?.labels ?? {})) {
    if (!validMetadataKey(key)) throw new ValidationError(`Invalid inheritedMetadata label key: "${key}"`);
    if (reservedMetadataKey(key)) throw new ValidationError(`inheritedMetadata label "${key}" is set by the operator`);
    if (typeof value !== 'string' || value.length > 63 || !LABEL_VALUE.test(value)) {
      throw new ValidationError(`Invalid inheritedMetadata label value for "${key}": "${String(value)}"`);
    }
  }
  for (const [key, value] of Object.entries(spec.inheritedMetadata?.annotations ?? {})) {
    if (!validMetadataKey(key)) throw new ValidationError(`Invalid inheritedMetadata annotation key: "${key}"`);
    if (key.startsWith(`${API_GROUP}/`)) throw new ValidationError(`inheritedMetadata annotation "${key}" is set by the operator`);
    if (typeof value !== 'string') throw new ValidationError(`Invalid inheritedMetadata annotation value for "${key}": must be a string`);
  }
}

function validateBackupDestination(field: string, type?: string, verify?: boolean): void {
  if (type === 'physical' && verify) {
    throw new ValidationError(`${field}: verify is supported for logical backups only`);
  }
}

/** Backup target: "primary" or "prefer-standby" */
function validateTarget(field: string, target?: string): void {
  if (target !== undefined && !['primary', 'prefer-standby'].includes(target)) {
    throw new ValidationError(`${field}.target "${target}" is invalid: use "primary" or "prefer-standby"`);
  }
}

/** retentionPolicy: "<n>d", "<n>w" or "<n>m" (CloudNativePG's format) */
function validateRetention(field: string, policy?: string): void {
  if (policy !== undefined && !/^[1-9][0-9]*[dwm]$/.test(policy)) {
    throw new ValidationError(`${field}.retentionPolicy "${policy}" is invalid: use <n>d, <n>w or <n>m (e.g. "30d")`);
  }
}

/**
 * The object stores of a source or destination: at most one of s3, azureBlob and gcs, each with
 * its container or bucket (`field` is the path of the resource's fields, e.g. "spec"; s3 is
 * checked by validateS3 or the cluster's own checks)
 */
export function validateObjectStores(
  field: string,
  fields: ObjectStoreFields | undefined,
  names: { s3: string; azureBlob: string; gcs: string } = { s3: 's3', azureBlob: 'azureBlob', gcs: 'gcs' },
): void {
  const set = objectStoreFieldsSet(fields);
  if (set.length > 1) {
    throw new ValidationError(`${field}: ${set.map((f) => names[f]).join(' and ')} exclude each other (one object store)`);
  }
  const azure = fields?.azureBlob;
  if (azure) {
    const at = `${field}.${names.azureBlob}`;
    // the account and container names as Azure takes them
    if (!azure.storageAccount || !/^[a-z0-9]{3,24}$/.test(azure.storageAccount)) {
      throw new ValidationError(`${at}.storageAccount is required: 3 to 24 lowercase letters and digits`);
    }
    if (!azure.container || !/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/.test(azure.container)) {
      throw new ValidationError(`${at}.container is required: 3 to 63 lowercase letters, digits and hyphens`);
    }
    if (azure.endpoint !== undefined && !/^https?:\/\/[^\s]+$/.test(azure.endpoint)) {
      throw new ValidationError(`${at}.endpoint must be an http:// or https:// URL`);
    }
    if (azure.secretRef && (!azure.secretRef.name || azure.secretRef.name.trim() === '')) {
      throw new ValidationError(`${at}.secretRef.name is required`);
    }
  }
  const gcs = fields?.gcs;
  if (gcs) {
    const at = `${field}.${names.gcs}`;
    if (!gcs.bucket || gcs.bucket.trim() === '') throw new ValidationError(`${at}.bucket is required`);
    if (gcs.endpoint !== undefined && !/^https?:\/\/[^\s]+$/.test(gcs.endpoint)) {
      throw new ValidationError(`${at}.endpoint must be an http:// or https:// URL`);
    }
    if (gcs.secretRef && (!gcs.secretRef.name || gcs.secretRef.name.trim() === '')) {
      throw new ValidationError(`${at}.secretRef.name is required`);
    }
  }
}

/** A bucket and credentials Secret are required for S3 sources and destinations */
function validateS3(field: string, s3?: S3BackupConfiguration): void {
  if (!s3) return;
  if (!s3.bucket || s3.bucket.trim() === '') throw new ValidationError(`${field}.s3.bucket is required`);
  if (s3.secretRef && (!s3.secretRef.name || s3.secretRef.name.trim() === '')) {
    throw new ValidationError(`${field}.s3.secretRef.name is required`);
  }
  validateS3Encryption(`${field}.s3`, s3);
}

/** client, encryption (SSE-S3 or SSE-KMS) or sseCustomerKey (SSE-C), at the path of the S3 configuration */
export function validateS3Encryption(path: string, s3: S3BackupConfiguration): void {
  if (s3.client !== undefined && s3.client !== 'aws' && s3.client !== 'agent') {
    throw new ValidationError(`${path}.client "${s3.client}" is invalid: use "aws" (the aws CLI) or "agent" (fb-agent objects)`);
  }
  if (s3.encryption !== undefined && s3.encryption !== 'AES256' && s3.encryption !== 'aws:kms') {
    throw new ValidationError(`${path}.encryption "${s3.encryption}" is invalid: use "AES256" (SSE-S3) or "aws:kms" (SSE-KMS)`);
  }
  if (s3.kmsKeyId !== undefined && (s3.encryption !== 'aws:kms' || s3.kmsKeyId.trim() === '')) {
    throw new ValidationError(`${path}.kmsKeyId needs encryption "aws:kms" and a key id`);
  }
  if (s3.sseCustomerKey) {
    if (!s3.sseCustomerKey.name || s3.sseCustomerKey.name.trim() === '') {
      throw new ValidationError(`${path}.sseCustomerKey.name is required`);
    }
    if (s3.sseCustomerKey.key !== undefined && !/^[-._a-zA-Z0-9]+$/.test(s3.sseCustomerKey.key)) {
      throw new ValidationError(`${path}.sseCustomerKey.key "${s3.sseCustomerKey.key}" is not a valid Secret key`);
    }
    if (s3.encryption !== undefined) {
      throw new ValidationError(`${path}.sseCustomerKey and ${path}.encryption cannot be combined: SSE-C is the encryption`);
    }
  }
}

/** spec.database: the name of a FirebirdDatabase, for logical and physical backups */
function validateBackupDatabase(field: string, type?: string, database?: string): void {
  if (database === undefined) return;
  if (!/^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$/.test(database) || database.length > 253) {
    throw new ValidationError(`${field}.database "${database}" must be the name of a FirebirdDatabase`);
  }
  if (type === 'volumeSnapshot') {
    throw new ValidationError(`${field}.database: a volume snapshot covers the whole volume, not one FirebirdDatabase (take a logical or physical backup of it)`);
  }
}

/** Database file names created on the primary: a plain file name */
const DATABASE_FILE_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;

/** Server-side backup paths: inside the data directory, no parent references */
function validateServerPath(field: string, path: string): void {
  if (path.split('/').includes('..')) throw new ValidationError(`${field} must not contain ".."`);
  if (path.startsWith('/') && !path.startsWith('/var/lib/firebird/data/')) {
    throw new ValidationError(`${field} must be inside /var/lib/firebird/data`);
  }
}

/**
 * Validates a FirebirdBackup custom resource specification.
 */
export function validateBackupSpec(backup: FirebirdBackup): void {
  if (!backup.spec?.clusterName || backup.spec.clusterName.trim() === '') {
    throw new ValidationError('FirebirdBackup clusterName is required');
  }
  if (backup.spec.type && !['logical', 'physical', 'volumeSnapshot'].includes(backup.spec.type)) {
    throw new ValidationError(`Invalid backup type: ${backup.spec.type}. Must be 'logical', 'physical' or 'volumeSnapshot'.`);
  }
  const snapshotErrors = volumeSnapshotSpecErrors(backup.spec, 'spec');
  if (snapshotErrors.length > 0) throw new ValidationError(snapshotErrors.join('; '));
  if (backup.spec.level !== undefined && ![0, 1, 2].includes(backup.spec.level)) {
    throw new ValidationError(`Invalid physical backup level: ${backup.spec.level}. Must be 0, 1, or 2.`);
  }
  validateObjectStores('spec', backup.spec);
  validateS3('spec', backup.spec.s3);
  validateBackupDestination('spec', backup.spec.type, backup.spec.verify);
  validateTarget('spec', backup.spec.target);
  validateBackupDatabase('spec', backup.spec.type, backup.spec.database);
}

/**
 * Validates a FirebirdRestore custom resource specification.
 */
export function validateRestoreSpec(restore: FirebirdRestore): void {
  if (!restore.spec?.clusterName || restore.spec.clusterName.trim() === '') {
    throw new ValidationError('FirebirdRestore clusterName is required');
  }
  const spec = restore.spec;
  if (spec.restoreType && !['logical', 'physical'].includes(spec.restoreType)) {
    throw new ValidationError(`Invalid restoreType: ${spec.restoreType}. Must be 'logical' or 'physical'.`);
  }
  if (!spec.backupName && !spec.backupPath) {
    throw new ValidationError('FirebirdRestore requires backupName or backupPath');
  }
  if (spec.backupName && spec.backupPath) {
    throw new ValidationError('FirebirdRestore backupName and backupPath are mutually exclusive');
  }
  if (spec.targetDatabase !== undefined && !DATABASE_FILE_PATTERN.test(spec.targetDatabase)) {
    throw new ValidationError(
      `Invalid targetDatabase "${spec.targetDatabase}": must be a file name (letters, digits, ".", "_", "-")`,
    );
  }
  validateObjectStores('spec', spec);
  validateS3('spec', spec.s3);
  const store = objectStoreOf(spec);
  if (spec.backupPath && !store) validateServerPath('backupPath', spec.backupPath);
  if (spec.incrementalBackupPaths?.length) {
    if (spec.restoreType !== 'physical' || spec.backupName) {
      throw new ValidationError('incrementalBackupPaths applies to physical restores from backupPath only');
    }
    // in an object store they are keys relative to its prefix, like backupPath
    if (!store) spec.incrementalBackupPaths.forEach((p, i) => validateServerPath(`incrementalBackupPaths[${i}]`, p));
  }
  const pitr = spec.pointInTime;
  if (pitr) {
    if (spec.restoreType && spec.restoreType !== 'physical') {
      throw new ValidationError('pointInTime applies to physical restores only');
    }
    validatePointInTime('pointInTime', pitr);
  }
}

/** Validates a point-in-time recovery target and journal archive (`field` names it in messages) */
function validatePointInTime(field: string, pitr: PointInTimeRecovery): void {
  if (pitr.targetTime !== undefined && pitr.targetSegment !== undefined) {
    throw new ValidationError(`${field}.targetTime and ${field}.targetSegment are mutually exclusive`);
  }
  if (pitr.targetTime !== undefined && (!RFC3339.test(pitr.targetTime) || Number.isNaN(Date.parse(pitr.targetTime)))) {
    throw new ValidationError(`Invalid ${field}.targetTime "${pitr.targetTime}": must be an RFC 3339 time, e.g. 2026-10-01T10:15:00Z`);
  }
  if (pitr.targetSegment !== undefined && (!Number.isSafeInteger(pitr.targetSegment) || pitr.targetSegment < 1)) {
    throw new ValidationError(`${field}.targetSegment must be a positive integer`);
  }
  validateObjectStores(`spec.${field}`, { s3: pitr.journalS3, azureBlob: pitr.journalAzureBlob, gcs: pitr.journalGCS }, POINT_IN_TIME_FIELDS);
  validateS3(`spec.${field}.journalS3`, pitr.journalS3);
}

/** The journal archive fields of spec.replication, and of a point-in-time recovery */
const JOURNAL_ARCHIVE_FIELDS = { s3: 'journalArchiveS3', azureBlob: 'journalArchiveAzureBlob', gcs: 'journalArchiveGCS' };
const POINT_IN_TIME_FIELDS = { s3: 'journalS3', azureBlob: 'journalAzureBlob', gcs: 'journalGCS' };

/** Whether two journal archives are the same place: S3's on the same endpoint, the others by account */
function sameJournalArchive(a: S3BackupConfiguration, b: S3BackupConfiguration): boolean {
  return storeKind(a) === 's3' && storeKind(b) === 's3' ? sameS3Location(a, b) : sameObjectStoreLocation(a, b);
}

/** Whether two S3 locations are the same bucket and prefix (on the same endpoint) */
function sameS3Location(a: S3BackupConfiguration, b: S3BackupConfiguration): boolean {
  const prefix = (s: S3BackupConfiguration) => (s.prefix ?? '').replace(/^\/+|\/+$/g, '');
  return a.bucket === b.bucket && prefix(a) === prefix(b) && (a.endpoint ?? '') === (b.endpoint ?? '');
}

/** RFC 3339 date-time (with a time zone offset), as accepted by pointInTime.targetTime */
const RFC3339 = /^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2}(\.\d+)?([Zz]|[+-]\d{2}:\d{2})$/;

/**
 * Validates a FirebirdScheduledBackup custom resource specification.
 */
export function validateScheduledBackupSpec(scheduledBackup: {
  spec: {
    clusterName: string;
    schedule: string;
    type?: string;
    level?: number;
    s3?: S3BackupConfiguration;
    retentionPolicy?: string;
    target?: string;
    verify?: boolean;
    database?: string;
    restoreDrill?: { schedule: string };
  };
}): void {
  if (!scheduledBackup.spec?.clusterName || scheduledBackup.spec.clusterName.trim() === '') {
    throw new ValidationError('FirebirdScheduledBackup clusterName is required');
  }
  if (!scheduledBackup.spec?.schedule || scheduledBackup.spec.schedule.trim().split(/\s+/).length !== 5) {
    throw new ValidationError(`Invalid scheduled backup schedule cron expression: "${scheduledBackup.spec?.schedule}". Standard 5-field cron expression required.`);
  }
  if (scheduledBackup.spec.type && !['logical', 'physical', 'volumeSnapshot'].includes(scheduledBackup.spec.type)) {
    throw new ValidationError(`Invalid backup type: ${scheduledBackup.spec.type}. Must be 'logical', 'physical' or 'volumeSnapshot'.`);
  }
  const snapshotErrors = volumeSnapshotSpecErrors(scheduledBackup.spec, 'spec');
  if (snapshotErrors.length > 0) throw new ValidationError(snapshotErrors.join('; '));
  if (scheduledBackup.spec.type === 'volumeSnapshot') {
    try {
      parseCron(scheduledBackup.spec.schedule);
    } catch (err) {
      throw new ValidationError(`Invalid scheduled backup schedule: ${(err as Error).message}`);
    }
  }
  if (scheduledBackup.spec.level !== undefined && ![0, 1, 2].includes(scheduledBackup.spec.level)) {
    throw new ValidationError(`Invalid physical backup level: ${scheduledBackup.spec.level}. Must be 0, 1, or 2.`);
  }
  validateObjectStores('spec', scheduledBackup.spec);
  validateS3('spec', scheduledBackup.spec.s3);
  validateBackupDestination('spec', scheduledBackup.spec.type, scheduledBackup.spec.verify);
  validateRetention('spec', scheduledBackup.spec.retentionPolicy);
  validateTarget('spec', scheduledBackup.spec.target);
  validateBackupDatabase('spec', scheduledBackup.spec.type, scheduledBackup.spec.database);
  const drill = scheduledBackup.spec.restoreDrill;
  if (drill !== undefined) {
    if (scheduledBackup.spec.type === 'volumeSnapshot') {
      throw new ValidationError('spec.restoreDrill is supported for logical and physical backups only');
    }
    if (typeof drill?.schedule !== 'string' || drill.schedule.trim() === '') {
      throw new ValidationError('spec.restoreDrill.schedule is required');
    }
    try {
      parseCron(drill.schedule);
    } catch (err) {
      throw new ValidationError(`Invalid spec.restoreDrill.schedule: ${(err as Error).message}`);
    }
  }
}

/**
 * Errors of spec.description and the PodMonitor relabelings (CloudNativePG's description,
 * podMonitorRelabelings and podMonitorMetricRelabelings), as the CRD rejects them
 */
export function sweepErrors(spec: FirebirdCluster['spec']): string[] {
  const errors: string[] = [];
  if (spec.description !== undefined && (typeof spec.description !== 'string' || spec.description.length > 1024)) {
    errors.push('description must be text of at most 1024 characters');
  }
  for (const field of ['podMonitorRelabelings', 'podMonitorMetricRelabelings'] as const) {
    const value = spec.monitoring?.[field];
    if (value === undefined) continue;
    if (!Array.isArray(value) || value.length > 64 || value.some((r) => !r || typeof r !== 'object' || Array.isArray(r))) {
      errors.push(`monitoring.${field} must be a list of at most 64 relabel configs`);
    }
  }
  return errors;
}
