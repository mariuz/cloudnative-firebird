import type { PointInTimeRecovery } from './backup';
import type { V1EphemeralVolumeSource, V1PodSecurityContext, V1ProjectedVolumeSource, V1SecurityContext } from '@kubernetes/client-node';
/**
 * Type definitions for the FirebirdCluster Custom Resource Definition.
 * Inspired by cloudnative-pg's Cluster CRD.
 */

/**
 * Specification for the Firebird superuser secret.
 */
/** Timings of one probe (Kubernetes Probe fields) */
export interface ProbeTimings {
  initialDelaySeconds?: number;
  periodSeconds?: number;
  timeoutSeconds?: number;
  failureThreshold?: number;
  /** Readiness only: liveness and startup probes need 1 */
  successThreshold?: number;
}

/** spec.probes */
export interface InstanceProbes {
  liveness?: ProbeTimings;
  readiness?: ProbeTimings;
  /** The startup probe; set without startDelay it gets these timings (30 failures of 10 s by default) */
  startup?: ProbeTimings;
}

export interface SuperuserSecretRef {
  /** Name of the Kubernetes Secret containing the superuser password */
  name: string;
}

/**
 * Storage configuration for a Firebird cluster.
 */
export interface StorageConfiguration {
  /** Size of the PersistentVolumeClaim (e.g. "1Gi", "10Gi") */
  size: string;
  /** Optional StorageClass name for the PVC */
  storageClass?: string;
}

/**
 * Resource requirements for a container.
 */
export interface ResourceRequirements {
  limits?: {
    cpu?: string;
    memory?: string;
  };
  requests?: {
    cpu?: string;
    memory?: string;
  };
}

/**
 * S3 cloud object storage configuration for database backups.
 */
/** A replica cluster's source (spec.replica) */
export interface ReplicaClusterConfiguration {
  /** true: follow the source; false: promote this cluster to a primary of its own (once) */
  enabled: boolean;
  /**
   * The source cluster's journal archive (its replication.journalArchiveS3); exactly one of
   * journalS3, journalAzureBlob and journalGCS
   */
  journalS3?: S3BackupConfiguration;
  /** The source's journal archive in Azure Blob Storage (its journalArchiveAzureBlob; since v0.191.0) */
  journalAzureBlob?: AzureBlobConfiguration;
  /** The source's journal archive in Google Cloud Storage (its journalArchiveGCS; since v0.191.0) */
  journalGCS?: GCSConfiguration;
  /** Seconds between two looks at the archive (default 30) */
  pollIntervalSeconds?: number;
}

/** A replica cluster's state (status.replicaCluster) */
export interface ReplicaClusterStatus {
  /** Following the source, being promoted, or promoted */
  phase: 'Following' | 'Promoting' | 'Promoted';
  /** The source's last segment the replica applied */
  appliedSegment?: number;
  /** The last segment in the source's journal archive */
  archivedSegment?: number;
  /** The follower's last problem, or what happens */
  message?: string;
  /** The instance pod being restarted to promote it */
  promotingPodUid?: string;
  promotionTime?: string;
}

export interface S3BackupConfiguration {
  /** S3 Endpoint URL (e.g., "https://s3.us-east-1.amazonaws.com" or MinIO endpoint) */
  endpoint?: string;
  /** S3 Bucket name for archiving backups */
  bucket: string;
  /** AWS/S3 Region (defaults to "us-east-1") */
  region?: string;
  /**
   * Secret containing AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY. Without it the S3 client uses
   * the credentials of its environment, e.g. workload identity through spec.serviceAccountName
   * (EKS IRSA or Pod Identity) or the node's instance profile.
   */
  secretRef?: {
    name: string;
  };
  /** Object key prefix/folder inside bucket */
  prefix?: string;
  /**
   * The client of the uploads and downloads: "agent", `fb-agent objects` in the instance image,
   * over S3's own API (docs/object-stores.md). "aws" (the aws CLI) was removed in v0.193.0: the
   * webhook refuses it, and a resource stored with it runs on the agent.
   */
  client?: 'aws' | 'agent';
  /** Removed in v0.193.0 with the aws CLI: the webhook refuses it, and it is ignored when stored */
  clientImage?: string;
  /**
   * Server-side encryption of the objects written: "AES256" (SSE-S3, keys managed by S3) or
   * "aws:kms" (SSE-KMS). Reading them needs no setting. Without it the bucket's default applies.
   */
  encryption?: 'AES256' | 'aws:kms';
  /** SSE-KMS: the KMS key (id, ARN or alias) instead of the AWS-managed one; with encryption "aws:kms" */
  kmsKeyId?: string;
  /**
   * SSE-C: the objects are encrypted with this key, held by the client and sent with every
   * upload and download. A Secret holding the 32-byte key itself (not base64-encoded inside the
   * Secret's data, e.g. `kubectl create secret generic s3-key --from-file=SSE_C_KEY=key.bin`),
   * under `key` (default "SSE_C_KEY"). The key must never change: the objects written with it
   * cannot be read with another one. Not combined with encryption.
   */
  sseCustomerKey?: {
    name: string;
    key?: string;
  };
}

/**
 * An Azure Blob Storage container (docs/object-stores.md, since v0.189.0): the transfers run
 * through `fb-agent objects`, over Azure's own API. Objects are encrypted at rest by the service.
 */
export interface AzureBlobConfiguration {
  /** The storage account */
  storageAccount: string;
  /** The container */
  container: string;
  /** Object key prefix/folder inside the container */
  prefix?: string;
  /**
   * The account's Blob endpoint instead of https://<storageAccount>.blob.core.windows.net (e.g.
   * Azurite: http://azurite:10000/devstoreaccount1)
   */
  endpoint?: string;
  /**
   * Secret holding AZURE_STORAGE_ACCOUNT_KEY (the account key) or AZURE_STORAGE_SAS_KEY (a SAS
   * token). Without it the pods use AKS workload identity (labelled
   * azure.workload.identity/use, through spec.serviceAccountName) or a managed identity.
   */
  secretRef?: {
    name: string;
  };
}

/**
 * A Google Cloud Storage bucket (docs/object-stores.md, since v0.189.0): the transfers run
 * through `fb-agent objects`, over GCS's own API. Objects are encrypted at rest by the service.
 */
export interface GCSConfiguration {
  /** The bucket */
  bucket: string;
  /** Object key prefix/folder inside the bucket */
  prefix?: string;
  /**
   * Secret holding APPLICATION_CREDENTIALS, a service account's JSON key. Without it the pods use
   * Application Default Credentials: GKE workload identity through spec.serviceAccountName.
   */
  secretRef?: {
    name: string;
  };
  /** The storage API's base URL instead of https://storage.googleapis.com (tests) */
  endpoint?: string;
}

/**
 * Backup configuration for a Firebird cluster.
 */
export interface BackupConfiguration {
  /** Whether backups are enabled */
  enabled: boolean;
  /**
   * Backup strategy:
   * - 'logical': uses gbak tool (defaults to 'logical')
   * - 'physical': uses nbackup tool
   */
  type?: 'logical' | 'physical';
  /**
   * nbackup level (for physical backups):
   * 0: Full physical base backup
   * 1, 2: Incremental physical backup
   * Defaults to 0.
   */
  level?: 0 | 1 | 2;
  /** Cron schedule for backups (e.g. "0 2 * * *") */
  schedule?: string;
  /**
   * How long scheduled backups are kept: "<n>d", "<n>w" or "<n>m" (30 days). Enforced for backups
   * to S3 and server-side backups (see
   * FirebirdScheduledBackupSpec.retentionPolicy).
   */
  retentionPolicy?: string;
  /** Upload backups to S3 instead of the primary's data directory */
  s3?: S3BackupConfiguration;
  /** Azure Blob Storage instead of S3 (since v0.189.0; at most one of s3, azureBlob and gcs) */
  azureBlob?: AzureBlobConfiguration;
  /** Google Cloud Storage instead of S3 (since v0.189.0; at most one of s3, azureBlob and gcs) */
  gcs?: GCSConfiguration;
  /**
   * Where the backup runs: "primary" (default) or "prefer-standby", a ready replica when one
   * qualifies (backups to S3 only; server-side backups always run on the primary)
   */
  target?: 'primary' | 'prefer-standby';
  /**
   * Restore each backup into a scratch database and validate it (gbak -c, then a full
   * validation); the backup fails when it does not restore or validate. Logical backups only.
   */
  verify?: boolean;
}

/**
 * NetworkPolicy configuration for database traffic isolation.
 */
export interface NetworkPolicyConfiguration {
  /** Whether to create a NetworkPolicy for the cluster */
  enabled: boolean;
  /** Ingress rules to allow incoming database connections on port 3050 */
  ingressFrom?: Array<{
    podSelector?: Record<string, string>;
    namespaceSelector?: Record<string, string>;
  }>;
}

/**
 * Configuration for the Prometheus exporter sidecar container.
 */
export interface ExporterConfiguration {
  /** Whether to run a Prometheus exporter sidecar container */
  enabled: boolean;
  /** Custom Docker image for the exporter container (default: "prom/firebird-exporter:latest") */
  image?: string;
  /** Container port for metrics scraping (default: 9108) */
  port?: number;
  /** Resource requests and limits for the exporter sidecar */
  resources?: ResourceRequirements;
  /** Environment variables for the exporter container */
  env?: Array<{ name: string; value?: string; valueFrom?: object }>;
}

/**
 * Monitoring configuration for a Firebird cluster.
 */
export interface MonitoringConfiguration {
  /** Whether to enable Prometheus metrics via PodMonitor */
  enablePodMonitor?: boolean;
  /** Prometheus metric relabelings of every PodMonitor endpoint (CloudNativePG's podMonitorMetricRelabelings) */
  podMonitorMetricRelabelings?: Array<Record<string, unknown>>;
  /** Prometheus relabelings of every PodMonitor endpoint (CloudNativePG's podMonitorRelabelings) */
  podMonitorRelabelings?: Array<Record<string, unknown>>;
  /** Whether to reconcile a Grafana dashboard ConfigMap for database metrics */
  enableGrafanaDashboard?: boolean;
  /** Metrics exporter sidecar configuration */
  exporter?: ExporterConfiguration;
  /**
   * Custom metrics queries (CloudNativePG's format) in ConfigMap keys: the metrics-exporter sidecar
   * of every instance runs them on each scrape (port 9187, /metrics; utils/custom-queries.ts)
   */
  customQueriesConfigMap?: Array<{ name: string; key: string }>;
  /** The same in Secret keys (queries of the same name: the last source wins, Secrets after ConfigMaps) */
  customQueriesSecret?: Array<{ name: string; key: string }>;
  /**
   * How the exporter runs them: "isql" (default: a process per query, the values as isql prints
   * them) or "agent" (the agent's own attachment, one per scrape, typed values; since v0.186.0)
   */
  customQueriesClient?: 'isql' | 'agent';
}

/**
 * Diagnostics configuration for online database integrity verification (gfix -v -full).
 */
export interface DiagnosticsConfiguration {
  /** Whether database integrity verification checks are enabled */
  enabled: boolean;
  /** Cron schedule for diagnostic execution (defaults to "0 4 * * 0") */
  schedule?: string;
  /** Database file name to check (defaults to spec.databaseName) */
  databaseName?: string;
}

/**
 * Encryption of client connections. Firebird has no TLS listener: connections are encrypted by
 * Firebird's wire protocol (WireCrypt, keyed by the Srp authentication), which Firebird 4 and
 * later already require by default.
 */
export interface TLSConfiguration {
  /**
   * Strict wire encryption: WireCrypt = Required and only the ChaCha64 / ChaCha plugins (not the
   * RC4-based Arc4), so a client that cannot use ChaCha (e.g. Firebird 3) is refused
   */
  enabled: boolean;
  /** Deprecated and ignored (no certificate is used); a TLSCertificateIgnored event says so */
  secretName?: string;
  /** Deprecated and ignored (no certificate is used); a TLSCertificateIgnored event says so */
  issuerRef?: {
    name: string;
    kind?: string;
    group?: string;
  };
}

/**
 * Replication configuration for a Firebird cluster.
 * Uses Firebird 4.0+ journal-based replication.
 */
export interface ReplicationConfiguration {
  /** Whether replication is enabled */
  enabled: boolean;
  /**
   * Replication mode (defaults to 'async'): 'async' ships journal segments to every replica;
   * 'sync' also makes one replica the synchronous standby, which applies every change before the
   * primary's commit completes (see synchronous).
   */
  mode?: 'sync' | 'async';
  /** Synchronous replication settings (mode sync) */
  synchronous?: SynchronousReplicationConfiguration;
  /**
   * Base directory for replication files on each instance's volume; journal, archive and
   * source directories are created below it (defaults to "/var/lib/firebird/data/replication")
   */
  journalDirectory?: string;
  /** Seconds after which a partially filled journal segment is archived and shipped (defaults to 10) */
  archiveTimeoutSeconds?: number;
  /** Hours archived segments are kept on the primary for replicas to fetch (defaults to 24) */
  segmentRetentionHours?: number;
  /**
   * Hours archived segments a replica has not applied yet are kept past segmentRetentionHours, so
   * a slow or stopped replica can catch up without being re-seeded (defaults to 168, at least
   * segmentRetentionHours)
   */
  maxSegmentRetentionHours?: number;
  /**
   * Delete archived segments on the primary as soon as every replica has applied them (and, with
   * journalArchiveS3, the archive Job has uploaded them), instead of keeping them for
   * segmentRetentionHours: the archive is bounded by the replicas' progress. New replicas are then
   * seeded from a replica rather than from the primary's offline bootstrap seed. Defaults to false.
   */
  pruneAppliedSegments?: boolean;
  /**
   * Allow seeding a new replica with a locked copy of the live primary when no ready replica
   * and no usable offline bootstrap seed exist (default true). The copy's in-flight
   * transactions, including those of the commit/TIP window (ISSUES.md, issue 2), are replayed
   * on the new replica. false never locks the primary: a new replica then waits for a ready
   * replica or a fresh offline seed (the primary's next clean restart).
   */
  allowLiveSeedFromPrimary?: boolean;
  /**
   * Automatic failover: when the primary pod has not been ready for delaySeconds, the most
   * advanced ready replica is promoted and the old primary is re-seeded when it returns. Replication
   * is asynchronous: transactions the replicas had not received are lost.
   */
  failover?: FailoverConfiguration;
  /** Cloud S3 storage configuration for continuous journal archiving (PITR) */
  journalArchiveS3?: S3BackupConfiguration;
  /**
   * The journal archive in Azure Blob Storage instead of S3 (since v0.190.0; at most one of
   * journalArchiveS3, journalArchiveAzureBlob and journalArchiveGCS)
   */
  journalArchiveAzureBlob?: AzureBlobConfiguration;
  /** The journal archive in Google Cloud Storage instead of S3 (since v0.190.0) */
  journalArchiveGCS?: GCSConfiguration;
  /** Cron schedule for archiving completed journal files to object storage */
  archiveSchedule?: string;
  /** Replication lag and readiness-aware routing of read-only traffic to replicas */
  readOnlyRouting?: ReadOnlyRoutingConfiguration;
}

/**
 * Smart read-only traffic routing configuration.
 * When enabled, the operator labels each pod with its role and routability and the
 * `-replica` Service only selects ready replicas whose reported replication lag is
 * within `maxLagSeconds`. Replication lag is read from the
 * `firebird.cloudnative-firebird.io/replication-lag-seconds` pod annotation, published
 * by the replication agent / metrics exporter.
 */
export interface ReadOnlyRoutingConfiguration {
  /** Whether lag-aware read-only routing is enabled */
  enabled: boolean;
  /** Maximum replication lag (seconds) for a replica to receive read traffic (defaults to 30) */
  maxLagSeconds?: number;
  /** Route read-only traffic to the primary when no replica is eligible (defaults to true) */
  fallbackToPrimary?: boolean;
}

/**
 * AutoSweep configuration for Firebird database transaction garbage collection.
 */
export interface AutoSweepConfiguration {
  /** Whether database sweeping is enabled */
  enabled: boolean;
  /** Cron schedule for sweep execution (defaults to "0 3 * * *") */
  schedule?: string;
  /** Database file name to sweep (defaults to spec.databaseName) */
  databaseName?: string;
}

/**
 * Custom firebird.conf settings.
 */
export interface FirebirdConfig {
  /** Key-value settings to project into firebird.conf */
  settings?: Record<string, string>;
}

/**
 * Cloud or file recovery settings for initial database bootstrapping.
 */
export interface BackupRecoveryConfiguration {
  /**
   * gbak backup to restore: the object key relative to s3.prefix (default "backup.fbk") when s3
   * is set, otherwise a file path readable from the init container (e.g. baked into imageName)
   */
  sourcePath?: string;
  /** S3 cloud storage source configuration */
  s3?: S3BackupConfiguration;
  /** Azure Blob Storage instead of S3 (since v0.189.0; at most one of s3, azureBlob and gcs) */
  azureBlob?: AzureBlobConfiguration;
  /** Google Cloud Storage instead of S3 (since v0.189.0; at most one of s3, azureBlob and gcs) */
  gcs?: GCSConfiguration;
  /**
   * Point-in-time recovery: sourcePath is an nbackup level 0 object key (with
   * incrementalPaths on top), and the journal archive in pointInTime.journalS3 (required) is
   * replayed on it up to the target. A recovery Job prepares the first instance's volume
   * before the instances start.
   */
  pointInTime?: PointInTimeRecovery;
  /** nbackup level 1 and 2 object keys applied on top of sourcePath (pointInTime only) */
  incrementalPaths?: string[];
  /**
   * Bootstrap from a VolumeSnapshot (a volumeSnapshot FirebirdBackup, or any snapshot of an
   * instance volume taken while its database was locked for backup): the first instance's volume
   * is created from it and a Job makes its database a normal one again, as of the lock
   * (utils/volume-snapshot.ts). Mutually exclusive with sourcePath, s3 and pointInTime.
   */
  volumeSnapshot?: VolumeSnapshotSource;
}

/** VolumeSnapshot a new cluster bootstraps from */
export interface VolumeSnapshotSource {
  /** Name of the VolumeSnapshot, in the cluster's namespace */
  name: string;
  /** Database file name on the snapshot's volume (defaults to this cluster's databaseName) */
  databaseName?: string;
}

/**
 * Target source cluster configuration for cluster-to-cluster cloning.
 */
export interface CloneConfiguration {
  /** Name of the source FirebirdCluster to clone from */
  sourceCluster: string;
  /** Namespace of the source FirebirdCluster (defaults to same namespace as target cluster) */
  namespace?: string;
  /** Database file name in the source cluster (defaults to this cluster's databaseName) */
  databaseName?: string;
  /**
   * Secret (key "password") in this namespace holding the source cluster's SYSDBA password.
   * Defaults to this cluster's superuserSecret.
   */
  superuserSecret?: {
    name: string;
  };
}

/**
 * Bootstrap configuration for initializing a new cluster.
 */
export interface BootstrapConfiguration {
  /** Inline DDL/DML SQL script to run on initial database creation */
  initSql?: string;
  /**
   * SQL scripts in Secrets and ConfigMaps, run after initSql on initial database creation
   * (CloudNativePG postInitSQLRefs): the Secrets' keys first, then the ConfigMaps', each in order
   */
  initSqlRefs?: {
    secretRefs?: Array<{ name: string; key: string }>;
    configMapRefs?: Array<{ name: string; key: string }>;
  };
  /** Cloud or file backup recovery configuration for database bootstrapping */
  recovery?: BackupRecoveryConfiguration;
  /** Source cluster configuration for cluster-to-cluster database cloning */
  clone?: CloneConfiguration;
}

/** Reference to an entry of an image catalog */
export interface ImageCatalogRef {
  /** FirebirdImageCatalog (default, in the cluster's namespace) or FirebirdClusterImageCatalog */
  kind?: 'FirebirdImageCatalog' | 'FirebirdClusterImageCatalog';
  /** Name of the catalog */
  name: string;
  /** Firebird major version: the catalog entry the cluster uses */
  major: number;
}

/**
 * Specification of a FirebirdCluster resource.
 */
export interface FirebirdClusterSpec {
  /** Free text about the cluster, shown by kubectl firebird status (CloudNativePG's description) */
  description?: string;
  /** Number of Firebird instances to run */
  instances: number;
  /**
   * Docker image name for Firebird.
   * Defaults to the operator's FIREBIRD_DEFAULT_IMAGE, or firebirdsql/firebird:latest
   */
  imageName?: string;
  /**
   * Image catalog (CloudNativePG's imageCatalogRef): the image is the catalog's entry for this
   * Firebird major version; changing the entry updates the cluster like a new imageName.
   * Mutually exclusive with imageName (utils/image-catalog.ts).
   */
  imageCatalogRef?: ImageCatalogRef;
  /** Reference to the Secret containing the superuser password (SYSDBA) */
  superuserSecret?: SuperuserSecretRef;
  /** Database file created in each instance's data directory (defaults to "mydb.fdb") */
  databaseName?: string;
  /** Storage configuration for the Firebird data files */
  storage: StorageConfiguration;
  /** Resource requirements for each Firebird container */
  resources?: ResourceRequirements;
  /** Backup configuration */
  backup?: BackupConfiguration;
  /** NetworkPolicy configuration */
  networkPolicy?: NetworkPolicyConfiguration;
  /** Monitoring configuration */
  monitoring?: MonitoringConfiguration;
  /** Replication configuration */
  /**
   * Segment TLS: the segment servers (replication: journal segments, seed copies; backup files)
   * and their clients talk over mutual TLS with a CA the operator manages for the cluster, done by
   * the agent itself (any Kubernetes version). Written on a new cluster's first reconcile when
   * unset (utils/segment-tls-default.ts).
   */
  segmentTLS?: { enabled?: boolean };
  replication?: ReplicationConfiguration;
  /**
   * Replica cluster (CloudNativePG replica clusters): the cluster follows another cluster's
   * journal archive in S3 as a read-only replica, for disaster recovery in another namespace or
   * Kubernetes cluster; enabled: false promotes it (utils/replica-cluster.ts)
   */
  replica?: ReplicaClusterConfiguration;
  /** AutoSweep configuration for periodic gfix database sweeping */
  autoSweep?: AutoSweepConfiguration;
  /** Diagnostics configuration for online database integrity checks */
  diagnostics?: DiagnosticsConfiguration;
  /** Custom firebird.conf configuration settings */
  config?: FirebirdConfig;
  /** TLS configuration for client and wire communication encryption */
  tls?: TLSConfiguration;
  /** Bootstrap options for initial database creation */
  bootstrap?: BootstrapConfiguration;
  /** Whether the operator should suspend reconciliation for this cluster */
  suspended?: boolean;
  /**
   * The PodDisruptionBudget of a cluster of several instances (CloudNativePG's enablePDB): false
   * removes it, so node drains can evict any instance (as during a node maintenance window)
   */
  enablePDB?: boolean;
  /**
   * Declarative hibernation: scales the cluster down to zero pods and suspends its
   * CronJobs while retaining PVCs, Services and configuration. Set back to false to resume.
   */
  hibernated?: boolean;
  /**
   * Node maintenance window (CloudNativePG's nodeMaintenanceWindow): while inProgress, the
   * cluster's PodDisruptionBudget is removed so node drains can evict its instances (a primary
   * evicted fails over as any primary lost, with automatic failover). Set it back to false after
   * the maintenance. reusePVC: false (default true) gives a replica whose pod cannot be scheduled
   * while the window is open a new volume, seeded again from the primary (utils/maintenance.ts).
   */
  nodeMaintenanceWindow?: { inProgress?: boolean; reusePVC?: boolean };
  /**
   * How the primary is updated during a rolling update with replication (CloudNativePG):
   * "unsupervised" (default) updates it automatically after the replicas; "supervised" waits
   * for a switchover (targetPrimary annotation) or a manual restart of the primary.
   */
  primaryUpdateStrategy?: 'unsupervised' | 'supervised';
  /**
   * How an unsupervised rolling update updates the primary: "restart" (default) restarts it in
   * place, "switchover" promotes an updated replica first.
   */
  primaryUpdateMethod?: 'restart' | 'switchover';
  /** Additional environment variables to pass to the Firebird container */
  env?: Array<{ name: string; value?: string; valueFrom?: object }>;
  /**
   * ConfigMaps and Secrets whose keys become environment variables of the Firebird container
   * (CloudNativePG envFrom); spec.env and the operator's own variables take precedence
   */
  envFrom?: Array<{
    configMapRef?: { name: string; optional?: boolean };
    secretRef?: { name: string; optional?: boolean };
    prefix?: string;
  }>;
  /**
   * A projected volume mounted read-only at /projected in the Firebird container
   * (CloudNativePG projectedVolumeTemplate): Secrets, ConfigMaps, the downward API, service
   * account tokens, e.g. client certificates or UDR configuration files
   */
  projectedVolumeTemplate?: V1ProjectedVolumeSource;
  /**
   * Size limits of the instances' ephemeral volumes (CloudNativePG ephemeralVolumesSizeLimit):
   * temporaryData is an emptyDir for Firebird's sort and temporary files (TempDirectories)
   */
  ephemeralVolumesSizeLimit?: { temporaryData?: string };
  /**
   * A generic ephemeral volume (a PersistentVolumeClaim template, deleted with the pod) for
   * Firebird's sort and temporary files instead of the emptyDir (CloudNativePG ephemeralVolumeSource)
   */
  ephemeralVolumeSource?: V1EphemeralVolumeSource;
  /** Node labels required for pod scheduling */
  nodeSelector?: Record<string, string>;
  /** Pod affinity and anti-affinity rules */
  affinity?: object;
  /** Node taint tolerations */
  tolerations?: Array<object>;
  /**
   * Anti-affinity among the cluster's instance pods (utils/scheduling.ts; CloudNativePG
   * affinity.enablePodAntiAffinity): on by default for new clusters, "preferred" on
   * kubernetes.io/hostname
   */
  podAntiAffinity?: {
    /** Unset: on for clusters created since v0.90.0 (the pod-anti-affinity annotation), off before */
    enabled?: boolean;
    /** "preferred" (default): instances may share a node when no other fits; "required": they stay pending instead */
    type?: 'preferred' | 'required';
    /** Node label whose values the instances spread over (default kubernetes.io/hostname) */
    topologyKey?: string;
  };
  /**
   * Topology spread constraints of the instance pods (Kubernetes TopologySpreadConstraint); one
   * without a labelSelector selects the cluster's instance pods
   */
  topologySpreadConstraints?: Array<object>;
  /**
   * Existing ServiceAccount for the instance pods and every Job of the cluster (backups,
   * restores, journal archiving, maintenance), e.g. for S3 access through workload identity
   * instead of static keys (CloudNativePG 1.29 serviceAccountName). Defaults to the namespace's
   * default ServiceAccount.
   */
  serviceAccountName?: string;
  /**
   * PriorityClass of every pod of the cluster: the instances and the operator's Jobs
   * (CloudNativePG priorityClassName)
   */
  priorityClassName?: string;
  /** Scheduler of every pod of the cluster (CloudNativePG schedulerName); the default scheduler if unset */
  schedulerName?: string;
  /** Pull policy of every container of the cluster's pods (CloudNativePG imagePullPolicy); the Kubernetes default if unset */
  imagePullPolicy?: 'Always' | 'IfNotPresent' | 'Never';
  /** Secrets for pulling the images of every pod of the cluster (CloudNativePG imagePullSecrets) */
  imagePullSecrets?: Array<{ name: string }>;
  /**
   * Labels and annotations the operator copies onto the resources it creates for the cluster:
   * the StatefulSet, the instance pods and volumes, the default Services, the
   * PodDisruptionBudget, the Jobs and CronJobs and their pods (CloudNativePG inheritedMetadata).
   * The operator's own keys win; keys removed here stay on existing resources.
   */
  inheritedMetadata?: { labels?: Record<string, string>; annotations?: Record<string, string> };
  /**
   * Seconds an instance pod may take to stop (its terminationGracePeriodSeconds; CloudNativePG
   * stopDelay). Kubernetes' 30 seconds if unset.
   */
  stopDelay?: number;
  /**
   * Seconds a stopping instance waits for its remote client attachments to end before the server
   * is stopped (CloudNativePG smartShutdownTimeout): a preStop hook, while the pod is already out
   * of the Services. Below stopDelay (or 30). No wait if unset or 0.
   */
  smartShutdownTimeout?: number;
  /**
   * Seconds the clients of the primary get to finish their work when a planned switchover stops
   * it (CloudNativePG switchoverDelay): the switchover Job waits up to this long for the primary's
   * remote client attachments to end before it stops writes, disconnecting the clients still
   * attached. New attachments are not refused meanwhile. 0 (the default) disconnects them at once.
   */
  switchoverDelay?: number;
  /**
   * Seconds an instance may take to start before it is restarted (CloudNativePG startDelay): a
   * startup probe on the server port, which holds the liveness probe back meanwhile. None if unset.
   */
  startDelay?: number;
  /** Timings of the instance probes (CloudNativePG probes), over the operator's defaults */
  probes?: InstanceProbes;
  /**
   * Runs every instance container as the image's firebird user (uid 84) with no capabilities, on
   * a writable copy of /opt/firebird: the instance pods meet the "restricted" Pod Security
   * Standard. Default false (the official image runs the server as root).
   */
  runAsFirebirdUser?: boolean;
  /**
   * Pod security context of the instance pods (CloudNativePG 1.28 podSecurityContext), merged
   * over the defaults: fsGroup 999, seccomp RuntimeDefault
   */
  podSecurityContext?: V1PodSecurityContext;
  /**
   * Security context of every instance container (CloudNativePG 1.28 securityContext), merged
   * over the defaults: no privilege escalation, all capabilities dropped except CHOWN,
   * DAC_OVERRIDE and FOWNER (the official image runs the server as root)
   */
  securityContext?: V1SecurityContext;
  /** Kubernetes Service type (defaults to ClusterIP) */
  serviceType?: 'ClusterIP' | 'NodePort' | 'LoadBalancer';
  /** Custom annotations to apply to primary and replica services */
  serviceAnnotations?: Record<string, string>;
  /** Managed resources: additional Services (CloudNativePG's spec.managed, utils/managed-services.ts) */
  managed?: ManagedConfiguration;
}

/** Resources the operator manages besides the cluster's own (CloudNativePG's spec.managed) */
export interface ManagedConfiguration {
  services?: ManagedServices;
}

/** Additional Services, and default Services turned off */
export interface ManagedServices {
  /** Default Services not to create: "ro" (the <name>-replica Service) */
  disabledDefaultServices?: Array<'ro'>;
  /** Services created in addition to the default ones */
  additional?: ManagedService[];
}

/** A Service of the cluster built from a template */
export interface ManagedService {
  /**
   * The instances it selects: "rw" the primary, "ro" the replicas (the read-routable ones with
   * replication.readOnlyRouting), "r" every instance
   */
  selectorType: 'rw' | 'ro' | 'r';
  /** How a changed template reaches the Service: "patch" (default) in place, "replace" recreates it */
  updateStrategy?: 'patch' | 'replace';
  serviceTemplate: {
    metadata: { name: string; labels?: Record<string, string>; annotations?: Record<string, string> };
    /**
     * Service spec fields (type, loadBalancerIP, loadBalancerSourceRanges, externalTrafficPolicy,
     * ...); the selector and the Firebird port are the operator's (ports[0].port and nodePort are
     * taken when set)
     */
    spec?: Record<string, unknown>;
  };
}

/**
 * Condition types for the FirebirdCluster status.
 */
export type ConditionType = 'Ready' | 'Progressing' | 'Degraded' | 'Paused' | 'Hibernated' | 'Fenced' | 'SegmentTLS' | 'ImageChange';
export type ConditionStatus = 'True' | 'False' | 'Unknown';

/**
 * A single status condition for the FirebirdCluster.
 */
export interface FirebirdClusterCondition {
  type: ConditionType;
  status: ConditionStatus;
  reason: string;
  message: string;
  lastTransitionTime: string;
  /** The cluster's metadata.generation this condition was computed for (CloudNativePG #11560) */
  observedGeneration?: number;
}

/**
 * Replication status of the cluster.
 */
export interface ReplicationStatus {
  /** Pod name of current primary database instance */
  primaryPod?: string;
  /** Number of active replicating secondary instances */
  activeReplicas?: number;
  /** Pods currently selected by the read-only `-replica` Service */
  readRoutablePods?: string[];
  /** Replicas excluded from read-only routing because of excessive replication lag */
  laggingReplicas?: string[];
  /** Last journal segment archived on the primary */
  lastArchivedSequence?: number;
  /** Replication position and lag of each replica, measured from the segment servers */
  replicas?: ReplicaLagStatus[];
  /** Archived segments the primary keeps for the replicas past segmentRetentionHours */
  segmentRetention?: SegmentRetentionStatus;
}

/** Segments kept on the primary for replicas that have not applied them */
export interface SegmentRetentionStatus {
  /** Lowest segment applied by a replica: the primary keeps every archived segment after it */
  floorSequence?: number;
  /** Last applied segment known for each replica, including replicas not ready now */
  replicas?: Array<{ name: string; appliedSequence: number }>;
}

/** A replica whose volume is being re-created */
export interface VolumeRecreationStatus {
  pod: string;
  /** UID of the claim being replaced: the request is done once a new claim serves a ready pod */
  claimUid: string;
}

/** Replication progress of one replica */
export interface ReplicaLagStatus {
  name: string;
  /** Journal segment applied by the replica (its replica control file) */
  appliedSequence?: number;
  /** Segments received but not applied yet */
  pendingSegments?: number;
  /** Segments archived on the primary after the applied one */
  lagSegments?: number;
  /** Age of the oldest archived segment not applied yet (0 when up to date) */
  lagSeconds?: number;
  /**
   * The replica applied a later segment than the primary last archived: it no longer follows the
   * primary (JournalBehindReplicas) and is re-seeded
   */
  aheadOfPrimary?: boolean;
  /**
   * The replica holds segments of another timeline than the primary's segments with those numbers
   * (a lost primary's, applied before a failover): its puller stopped, and it is re-seeded
   * (ReplicaDiverged)
   */
  diverged?: TimelineDivergence;
  /** Why the position could not be measured */
  error?: string;
  /**
   * The declarative databases it replicates beside the cluster database (status.replicatedDatabases),
   * measured as the cluster database is (`DB <file> ARCHIVED` and `DB <file> POSITION`)
   */
  databases?: DatabaseLagStatus[];
}

/** A replica's lag in one declarative database */
export interface DatabaseLagStatus {
  /** The database file */
  database: string;
  appliedSequence?: number;
  pendingSegments?: number;
  lagSegments?: number;
  lagSeconds?: number;
  /** Its segments diverged from the primary's (as ReplicaLagStatus.diverged) */
  diverged?: TimelineDivergence;
  /** Why it could not be measured (e.g. the replica has no copy yet) */
  error?: string;
}

/**
 * A replica whose last segment is on another timeline than the primary's segment with that number
 * (the agent's timeline.rs: a timeline per promotion, `DIVERGED`)
 */
export interface TimelineDivergence {
  /** The last segment the replica holds */
  segment: number;
  /** The timeline that segment is on at the replica */
  timeline: string;
  /** The timeline the primary's segment with that number is on */
  primaryTimeline: string;
}

/**
 * Per-instance storage status used to track PVC volume expansion.
 */
export interface VolumeStatus {
  /** PersistentVolumeClaim name */
  name: string;
  /** Storage currently requested by the PVC */
  requestedSize?: string;
  /** Actual capacity reported by the bound volume */
  capacity?: string;
  /**
   * Volume state:
   * - Ready: capacity matches the desired size
   * - Resizing: expansion requested and in progress
   * - ResizeFailed: expansion was rejected (e.g. StorageClass without allowVolumeExpansion)
   * - ShrinkRejected: desired size is smaller than the current request (PVCs cannot shrink)
   */
  state: 'Ready' | 'Resizing' | 'ResizeFailed' | 'ShrinkRejected';
  /** Additional detail about the volume state */
  message?: string;
}

/**
 * Status of a FirebirdCluster resource.
 */
export interface FirebirdClusterStatus {
  /** The cluster's metadata.generation the status and its conditions were computed for */
  observedGeneration?: number;
  /** The Firebird image of the cluster: spec.imageName, its image catalog's entry, or the operator default */
  image?: string;
  /** The managed Services the operator created (spec.managed.services.additional) */
  managedServices?: string[];
  /**
   * The declarative databases (FirebirdDatabase) replicated beside the cluster database, by file
   * name: those created on the primary (docs/multi-database-replication.md). Absent until the
   * first, empty after the last is removed
   */
  replicatedDatabases?: string[];
  /** A node maintenance window is in progress: the PodDisruptionBudget is removed */
  nodeMaintenance?: boolean;
  /** Total number of instances */
  instances?: number;
  /** Number of ready instances */
  readyInstances?: number;
  /** The instance pods, in order (CloudNativePG's instanceNames) */
  instanceNames?: string[];
  /** The Service clients write through: the primary's (CloudNativePG's writeService) */
  writeService?: string;
  /** The Service read-only clients use: <name>-replica with replication, else the primary's (CloudNativePG's readService) */
  readService?: string;
  /** Completion time of the latest completed FirebirdBackup of the cluster (utils/backup-status.ts) */
  lastSuccessfulBackup?: string;
  /** The same per backup type (logical, physical, volumeSnapshot) */
  lastSuccessfulBackupByMethod?: Partial<Record<'logical' | 'physical' | 'volumeSnapshot', string>>;
  /** Time of the latest failed FirebirdBackup of the cluster */
  lastFailedBackup?: string;
  /** Completion time of the oldest completed FirebirdBackup still present: the earliest point a restore can go back to */
  firstRecoverabilityPoint?: string;
  /** The same per backup type */
  firstRecoverabilityPointByMethod?: Partial<Record<'logical' | 'physical' | 'volumeSnapshot', string>>;
  /** Current phase of the cluster */
  phase?: 'Creating' | 'Running' | 'Updating' | 'Upgrading' | 'Degraded' | 'Deleting' | 'Paused' | 'Hibernated';
  /** Human-readable message about current status */
  phaseReason?: string;
  /** List of status conditions */
  conditions?: FirebirdClusterCondition[];
  /** Detailed replication status details */
  replicationStatus?: ReplicationStatus;
  /** Hash digest of current superuser secret for password rotation tracking */
  superuserSecretHash?: string;
  /** Per-instance PVC storage and volume expansion status */
  volumes?: VolumeStatus[];
  /**
   * Instances whose database is fenced (in full shutdown), as applied from the
   * fencedInstances annotation
   */
  fencedInstances?: string[];
  /** Since when the primary pod has not been ready (automatic failover) */
  primaryNotReadySince?: string;
  /**
   * Since when an automatic failover has been held for a synchronous standby to be ready
   * (synchronous.failoverQuorum)
   */
  failoverHeldSince?: string;
  /**
   * Highest journal segment sequence the journal archive Job listed for upload
   * (journalArchiveS3): a promoted replica's journal continues after it
   */
  journalArchiveSequence?: number;
  /** Planned switchover or failover in progress, or the last one */
  switchover?: SwitchoverStatus;
  /** Synchronous replication (replication.mode sync): the standby and its state */
  synchronous?: SynchronousStatus;
  /** Replicas being re-seeded (reseed annotation) */
  reseedingInstances?: string[];
  /** Replicas whose volume is being re-created (reseed=volume annotation) */
  recreatingVolumes?: VolumeRecreationStatus[];
  /** Label selector of the instance pods, for the scale subresource (HPA / VPA) */
  selector?: string;
  /** Rolling update in progress (replication clusters, primary last) */
  rollingUpdate?: RollingUpdateStatus;
  /** Check of a new spec.imageName before the instances run it (utils/major-upgrade.ts) */
  imageCheck?: ImageCheckStatus;
  /** Major version upgrade in progress, or the last one (utils/major-upgrade.ts) */
  majorUpgrade?: MajorUpgradeStatus;
  /** Replica cluster (spec.replica): following the source, or promoted */
  replicaCluster?: ReplicaClusterStatus;
}

/** Progress of a rolling update of the instance pods */
export interface RollingUpdateStatus {
  /** StatefulSet revision the instances are updated to */
  revision: string;
  /** Instances still running an older revision */
  outdatedInstances: string[];
  message: string;
  /** The primary pod restarted by the update (automatic failover waits for it to return) */
  primaryRestart?: { pod: string; uid: string; time: string };
}

/** Synchronous replication settings */
export interface SynchronousReplicationConfiguration {
  /**
   * 'required' (default): while the standby is unavailable, the primary's writes fail rather than
   * commit without it (CloudNativePG's dataDurability: required). 'preferred': the operator
   * detaches a standby that has not been ready for standbyUnavailableSeconds, and writes continue
   * asynchronously until a standby is attached again.
   */
  dataDurability?: 'required' | 'preferred';
  /** dataDurability preferred: how long the standby may be unavailable before it is detached (default 30) */
  standbyUnavailableSeconds?: number;
  /**
   * dataDurability required: a rolling update may detach the standby before it restarts it when no
   * other replica can take over (default false: it is restarted attached and writes wait until it
   * is ready again). Commits during its restart are then asynchronous, as with preferred; it is
   * attached again once ready.
   */
  detachForUpdates?: boolean;
  /**
   * How many synchronous standbys (default 1, at most instances - 1; CloudNativePG's number):
   * every commit is applied on all of them before it completes
   */
  number?: number;
  /**
   * Replacing an unavailable standby (since v0.202.0), the nearest Firebird comes to
   * CloudNativePG's "any N of M" quorum: Firebird waits for every sync_replica, so a commit cannot
   * complete on any number of standbys fewer than all of them. With this, a standby that has not
   * been ready for standbyUnavailableSeconds is replaced by a ready, caught-up replica (any of the
   * other replicas: the M) in one sync-standby Job, a single pause of writes, so commits stay
   * synchronous on number standbys (the N). Until then commits fail (required) as without it.
   * With no replica to replace it, required keeps waiting and preferred detaches it, as without
   * this. Default false.
   */
  replaceUnavailable?: boolean;
  /**
   * Quorum-based failover (since v0.203.0, CloudNativePG's failoverQuorum): an automatic failover
   * promotes only an attached synchronous standby, which has every committed transaction. When the
   * primary fails while none of them is ready, the failover is held (a FailoverHeld event and
   * status.failoverHeldSince) until one is ready or the primary recovers, instead of electing the
   * most advanced asynchronous replica, which may lack the last commits. Turn it off to let a held
   * failover elect a replica anyway. Default false.
   */
  failoverQuorum?: boolean;
  /**
   * Failure-domain-aware standbys (since v0.198.0, CloudNativePG 1.31): labels of the instance pods
   * (e.g. a zone label of your own) whose values make a failure domain. A standby is chosen in
   * another failure domain than the primary's when a ready replica there can be attached; otherwise
   * the usual choice applies. At most one of podFailureDomainKeys and nodeFailureDomainKeys.
   */
  podFailureDomainKeys?: string[];
  /**
   * The same with labels of the nodes the instances run on, e.g. ["topology.kubernetes.io/zone"]:
   * an outage of the primary's zone can then not stop the primary and its standby at once
   */
  nodeFailureDomainKeys?: string[];
  /**
   * Moving attached standbys out of the primary's failure domain (since v0.199.0; needs
   * podFailureDomainKeys or nodeFailureDomainKeys): standbys are chosen outside it when they are
   * attached, and not moved later. In the windows of this schedule, a standby in the primary's
   * failure domain (or in none) is replaced by a ready replica in another one: the replica is
   * attached first, then the standby detached, so commits stay synchronous throughout, and writes
   * pause twice (once per change of sync_replica).
   */
  rebalance?: SynchronousRebalanceConfiguration;
}

/** When synchronous standbys are moved out of the primary's failure domain */
export interface SynchronousRebalanceConfiguration {
  /** Cron schedule (UTC) of the windows' starts, e.g. "0 3 * * *" */
  schedule: string;
  /** How long each window lasts (default 60): a move starts only within it, and one started completes */
  windowMinutes?: number;
}

/** State of synchronous replication (mode sync) */
export interface SynchronousStatus {
  /** The standby of the last attach or detach (instance name) */
  standby: string;
  /** The primary it is attached to */
  primary: string;
  /** Attaching / Detaching: a sync-standby Job is running; Attached; Detached; Failed (the last Job) */
  phase: 'Attaching' | 'Attached' | 'Detaching' | 'Detached' | 'Failed';
  message?: string;
  /** When the phase was entered */
  time: string;
  /** Every standby attached to the primary (written since v0.61.0; before, the one standby) */
  standbys?: string[];
  /** Since when each attached standby has not been ready */
  unavailable?: Record<string, string>;
  /** Since when the attached standby has not been ready (statuses before v0.61.0) */
  unavailableSince?: string;
  /** A detach failed: not retried before this time */
  retryAfter?: string;
  /**
   * phase Attaching: the unavailable standby that standby replaces (synchronous.replaceUnavailable),
   * detached in the same Job
   */
  replacing?: string;
  /** A rebalance under way (synchronous.rebalance): the standby replaced, and the replica replacing it */
  rebalance?: { replacing: string; by: string; time: string };
}

/** Automatic failover settings */
export interface FailoverConfiguration {
  /** Whether the operator promotes a replica when the primary is unavailable (default false) */
  enabled?: boolean;
  /** How long the primary must be unavailable before a failover starts (default 30) */
  delaySeconds?: number;
  /**
   * Primary isolation check (CloudNativePG's isolationCheck): the primary puts its database into
   * full shutdown when it has reached neither the Kubernetes API server nor any other instance for
   * timeoutSeconds, so clients cut off with it cannot write while a replica is promoted. Enabled
   * by default with automatic failover.
   */
  isolationCheck?: IsolationCheckConfiguration;
  /**
   * The primary holds the cluster Lease itself (CloudNativePG's primary Lease, a promotion
   * mutex): a sidecar renews it while the primary's database is online and fences the database
   * when the Lease names another instance or cannot be renewed; the operator promotes a replica
   * only once the Lease has expired. Default false.
   */
  primaryLease?: PrimaryLeaseConfiguration;
}

/** Primary Lease settings */
export interface PrimaryLeaseConfiguration {
  /** Whether the primary holds and renews the Lease (default false) */
  enabled?: boolean;
  /** How long a renewal keeps the Lease valid (default 15, 5 to 120); renewed every third of it */
  durationSeconds?: number;
}

/** Primary isolation check settings */
export interface IsolationCheckConfiguration {
  /** Whether the primary fences itself when isolated (default true) */
  enabled?: boolean;
  /** How long the primary may be isolated before it fences itself (default 20) */
  timeoutSeconds?: number;
  /**
   * Whether the primary also fences itself when it still reaches the API server but neither the
   * operator nor any replica has reached it for contactTimeoutSeconds: cut off on the other side
   * of a partition, where the operator fails it over (default true). Only with replicas.
   */
  fenceWhenUnreached?: boolean;
  /** fenceWhenUnreached: how long nothing may have reached the primary (default 60, 45 to 3600) */
  contactTimeoutSeconds?: number;
}

/** State of a planned switchover */
export interface SwitchoverStatus {
  /** "switchover" (targetPrimary annotation) or "failover" (primary unavailable) */
  kind?: 'switchover' | 'failover';
  /** Instance being promoted (empty while a failover elects it) */
  target: string;
  /** Primary being demoted */
  from: string;
  phase: 'Electing' | 'Stopping' | 'Promoting' | 'Completed' | 'Failed';
  message?: string;
  startTime?: string;
  completionTime?: string;
  /** Pod UIDs of the target and the old primary when they were restarted (directive tokens) */
  targetToken?: string;
  fromToken?: string;
  /** Replicas that were not ready when the primary moved, with their pod UIDs: re-seeded */
  reseed?: Record<string, string>;
  /** The target was promoted without a restart (planned switchover, segment server PROMOTE) */
  promotedInPlace?: boolean;
  /**
   * A planned switchover being cancelled (since v0.197.0): targetPrimary was set back to the old
   * primary while it stopped writes; its Job is deleted, and the old primary brought back online
   * unless the Job had promoted the target already
   */
  cancelling?: boolean;
}

/**
 * FirebirdCluster is the Schema for the firebirdclusters API.
 */
export interface FirebirdCluster {
  apiVersion: 'firebird.cloudnative-firebird.io/v1';
  kind: 'FirebirdCluster';
  metadata: {
    name: string;
    namespace?: string;
    uid?: string;
    resourceVersion?: string;
    generation?: number;
    labels?: Record<string, string>;
    annotations?: Record<string, string>;
    /** Set while the cluster is being deleted (with orphan propagation, until its dependents are released) */
    deletionTimestamp?: string | Date;
  };
  spec: FirebirdClusterSpec;
  status?: FirebirdClusterStatus;
}

/**
 * FirebirdClusterList is a list of FirebirdCluster resources.
 */
export interface FirebirdClusterList {
  apiVersion: 'firebird.cloudnative-firebird.io/v1';
  kind: 'FirebirdClusterList';
  metadata: {
    resourceVersion?: string;
  };
  items: FirebirdCluster[];
}

/**
 * Firebird image of clusters without spec.imageName: the operator's FIREBIRD_DEFAULT_IMAGE
 * environment variable (e.g. a mirror in a private registry, or another Firebird version), or
 * firebirdsql/firebird:latest. Changing it updates those clusters like any image change.
 */
/**
 * Check of a new image (spec.imageName) against the one the instances run: the on-disk structure
 * (ODS, "major.minor") of a database each image creates, and its server version
 */
export interface ImageCheckStatus {
  /** Image the instances run */
  from: string;
  /** Image of spec.imageName */
  to: string;
  /**
   * Checking: the image check Job runs; Compatible: same major ODS, rolled out as usual;
   * Upgrade: newer major ODS, the databases are converted (majorUpgrade); Refused: older major
   * ODS (Firebird cannot open a newer one); Failed: the check failed
   */
  phase: 'Checking' | 'Compatible' | 'Upgrade' | 'Refused' | 'Failed';
  fromOds?: string;
  toOds?: string;
  fromVersion?: string;
  toVersion?: string;
  message?: string;
}

/**
 * Major version upgrade (CloudNativePG's offline major upgrade): every instance stops, Jobs
 * convert the databases on the instance volumes with gbak (backup with the old image, restore with
 * the new one), and the instances start on the new image, the replicas seeded again
 */
export interface MajorUpgradeStatus {
  from: string;
  to: string;
  fromOds: string;
  toOds: string;
  fromVersion?: string;
  toVersion?: string;
  /** The primary when the upgrade started: its database is converted, the replicas' discarded */
  primary?: string;
  /**
   * Stopping: the instances stop; Converting: the conversion Jobs run; Starting: the instances
   * start on the new image; Completed; Failed: a conversion Job failed (the cluster stays stopped)
   */
  phase: 'Stopping' | 'Converting' | 'Starting' | 'Completed' | 'Failed';
  /** Instance volumes converted */
  converted?: string[];
  message?: string;
  startTime?: string;
  completionTime?: string;
}

export const DEFAULT_FIREBIRD_IMAGE = process.env.FIREBIRD_DEFAULT_IMAGE?.trim() || 'firebirdsql/firebird:latest';

/** API group for the FirebirdCluster CRD */
export const API_GROUP = 'firebird.cloudnative-firebird.io';

/**
 * Pauses the reconciliation of one FirebirdBackup, FirebirdScheduledBackup, FirebirdRestore or
 * FirebirdUser when set to "true" (CloudNativePG 1.29 cnpg.io/reconciliationDisabled): the
 * operator leaves the resource, its status and its Jobs / CronJob alone until it is removed.
 */
export const RECONCILIATION_DISABLED_ANNOTATION = `${API_GROUP}/reconciliationDisabled`;

/** Whether reconciliation is paused for the object */
export function reconciliationDisabled(obj: { metadata?: { annotations?: Record<string, string> } }): boolean {
  return obj.metadata?.annotations?.[RECONCILIATION_DISABLED_ANNOTATION]?.trim().toLowerCase() === 'true';
}

/** API version for the FirebirdCluster CRD */
export const API_VERSION = 'v1';

/** Plural name of the FirebirdCluster resource */
export const RESOURCE_PLURAL = 'firebirdclusters';

/** Singular name of the FirebirdCluster resource */
export const RESOURCE_SINGULAR = 'firebirdcluster';

/** Kind of the FirebirdCluster resource */
export const RESOURCE_KIND = 'FirebirdCluster';
