import { clusterImage } from './image-catalog';
import { replicaJournalOf } from './object-store-fields';
import { buildArchiveFollowerContainer, replicaClusterFollowing } from './replica-cluster';
import { instanceAffinity, instanceTopologySpreadConstraints } from './scheduling';
import { withSegmentTls } from './segment-tls-pods';
import { withPrimaryLease } from './primary-lease';
import { clusterPodSettings, inheritMetadata, instanceEnvFrom, projectedVolume, projectedVolumeMount, PROJECTED_VOLUME, withPodPullPolicy } from './pod-settings';
import { instanceProbes, SEGMENT_SERVER_LIVENESS, smartShutdownLifecycle, terminationGracePeriod } from './lifecycle';
import { parseQuantity } from './storage';
import { TEMP_VOLUME, tempDirectorySettings, tempVolume, tempVolumeMount } from './temp-volume';
import { ENTRYPOINT_INIT_DIR, INIT_SQL_VOLUME, initSqlVolume } from './init-sql';
import { buildMetricsExporterContainer, customQueriesEnabled, customQueriesVolume, METRICS_EXPORTER_PORT_NAME } from './custom-queries';
import { createHash } from 'crypto';
import {
  V1StatefulSet,
  V1Service,
  V1CronJob,
  V1Lease,
  V1PodDisruptionBudget,
  V1ConfigMap,
  V1NetworkPolicy,
  V1NetworkPolicyIngressRule,
  V1MicroTime,
  V1Container,
  V1PodSecurityContext,
  V1PodSpec,
  V1SecurityContext,
  V1OwnerReference,
} from '@kubernetes/client-node';
import {
  FirebirdCluster,
  API_GROUP,
  RESOURCE_KIND,
} from '../types';
import { READ_ROUTABLE_LABEL, ROLE_LABEL } from './routing';
import { bootstrapPodLabels, bootstrapVolumes, buildBootstrapInitContainers, s3ClientVolumes } from './backup';
import { AGENT_PATH, withAgent, withAgentInJob } from './agent';
import { databaseOnlineCheck } from './fencing';
import { PENDING_DROPS_DIR, pendingDropsConfigMapName, pendingDropsInitScript } from './pending-drops';
import {
  PRIMARY_KEY,
  REPLICATION_SCRIPTS,
  REPLICATED_DATABASES_KEY,
  replicatedDatabaseFiles,
  replicatedDatabasesWired,
  JOB_SCRIPTS,
  RESEED_KEY,
  PROMOTE_KEY,
  DEMOTE_KEY,
  SEED_SOURCES_KEY,
  PEER_ADDRESSES_KEY,
  SEGMENT_PORT,
  OPERATOR_CONFIG_DIR,
  buildReplicationConf,
  buildReplicationContainers,
  instanceHost,
  replicationEnabled,
} from './replication';

/** The label key used to identify cluster resources */
export const CLUSTER_LABEL = `${API_GROUP}/cluster`;

/** Returns the set of labels to apply to all cluster resources */
export function clusterLabels(name: string): Record<string, string> {
  return {
    'app.kubernetes.io/name': 'firebird',
    'app.kubernetes.io/component': 'database',
    'app.kubernetes.io/managed-by': 'cloudnative-firebird-operator',
    [CLUSTER_LABEL]: name,
  };
}

/**
 * Label selector for the cluster's instance pods. Job pods (backups, fencing, switchover, users)
 * carry the cluster label too, with another component.
 */
export function instancePodSelector(name: string): string {
  return `${CLUSTER_LABEL}=${name},app.kubernetes.io/component=database`;
}

/** Keeps the StatefulSet instance pods (`<cluster>-<ordinal>`) of a pod list */
export function instancePods<T extends { metadata?: { name?: string } }>(items: T[], name: string): T[] {
  const pattern = new RegExp(`^${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}-\\d+$`);
  return items.filter((p) => pattern.test(p.metadata?.name ?? ''));
}

/**
 * Applies the cluster hibernation state to an operator-managed CronJob:
 * scheduled work is suspended while the cluster is hibernated.
 */
export function withHibernation<T extends V1CronJob>(cronJob: T, cluster: FirebirdCluster): T {
  if (cronJob.spec) cronJob.spec.suspend = Boolean(cluster.spec.hibernated);
  return cronJob;
}

/** Data directory of the official firebirdsql/firebird image (FIREBIRD_DATA); the PVC is mounted here */
export const FIREBIRD_DATA_DIR = '/var/lib/firebird/data';

/**
 * The security database (users and their passwords) lives on the instance volume. The official
 * image keeps it in /opt/firebird on the container filesystem, so every container restart would
 * drop all users but SYSDBA (which the entrypoint recreates).
 */
export const SECURITY_DIR = `${FIREBIRD_DATA_DIR}/system`;
export const SECURITY_DB_PATH = `${SECURITY_DIR}/security.fdb`;

/**
 * Init container that seeds the persistent security database from the image on first start and
 * writes a databases.conf whose `security.db` alias (used by the image entrypoint to set the SYSDBA
 * password) points at it. The server itself is pointed there with SecurityDatabase.
 */
export function buildSecurityDbInitContainer(image: string): V1Container {
  return {
    name: 'security-db-init',
    image,
    command: ['/bin/sh', '-c'],
    args: [
      [
        'set -eu',
        `d=${SECURITY_DIR}`,
        'mkdir -p "$d"',
        'if [ ! -f "$d/security.fdb" ]; then',
        '  cp /opt/firebird/security[0-9]*.fdb "$d/security.fdb.tmp"',
        '  mv "$d/security.fdb.tmp" "$d/security.fdb"',
        '  echo "security database created from the image"',
        'fi',
        // users whose FirebirdUser was deleted while this instance was down (utils/pending-drops.ts)
        pendingDropsInitScript(SECURITY_DB_PATH),
        `printf '%s\n' 'security.db = ${SECURITY_DB_PATH}' '{' '    RemoteAccess = false' '    DefaultDbCachePages = 256' '}' > "$d/databases.conf"`,
        // as root; running as the firebird user (runAsFirebirdUser) it owns what it writes
        '[ "$(id -u)" -ne 0 ] || chown -R firebird:firebird "$d"',
      ].join('\n'),
    ],
    env: [{ name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } }],
    volumeMounts: [
      { name: 'firebird-data', mountPath: FIREBIRD_DATA_DIR },
      { name: PENDING_DROPS_VOLUME, mountPath: PENDING_DROPS_DIR, readOnly: true },
    ],
  };
}

/** Volume of the pending user drops ConfigMap (optional: it only exists once a drop is pending) */
const PENDING_DROPS_VOLUME = 'pending-user-drops';

/** Default database file created in each instance */
export const DEFAULT_DATABASE_NAME = 'mydb.fdb';

/** Returns the database file name managed by the cluster */
export function databaseName(cluster: FirebirdCluster): string {
  return cluster.spec.databaseName ?? DEFAULT_DATABASE_NAME;
}

/** Wire encryption plugins allowed with tls.enabled: ChaCha only, not the RC4-based Arc4 */
export const STRICT_WIRE_CRYPT_PLUGINS = 'ChaCha64, ChaCha';

/**
 * Returns the effective firebird.conf settings. Firebird 4 and later already require wire
 * encryption on the server (WireCrypt = Required, with Srp256 authentication, whose session key
 * the encryption uses); tls.enabled makes it explicit and leaves out the Arc4 plugin, so a client
 * that offers only Arc4 (e.g. Firebird 3) is refused.
 */
export function firebirdConfSettings(cluster: FirebirdCluster): Record<string, string> {
  // the temporary volume, when there is one (utils/temp-volume.ts)
  const settings = { ...tempDirectorySettings(cluster), ...(cluster.spec.config?.settings ?? {}) };
  if (cluster.spec.tls?.enabled) {
    settings['WireCrypt'] ??= 'Required';
    settings['WireCryptPlugin'] ??= STRICT_WIRE_CRYPT_PLUGINS;
  }
  return settings;
}

/**
 * SYSDBA credentials for Firebird client tools (gfix, gbak, fbsvcmgr, isql), which read
 * ISC_USER / ISC_PASSWORD from the environment so the password never appears in process args.
 */
export function superuserClientEnv(cluster: FirebirdCluster): Array<{ name: string; value?: string; valueFrom?: object }> {
  const secret = cluster.spec.superuserSecret;
  return [
    { name: 'ISC_USER', value: 'SYSDBA' },
    secret
      ? { name: 'ISC_PASSWORD', valueFrom: { secretKeyRef: { name: secret.name, key: 'password' } } }
      : { name: 'ISC_PASSWORD', value: 'masterkey' },
  ];
}

/**
 * Sidecar of instances without replication: the segment server in its files-only mode, through
 * which backup and restore Jobs copy, list and delete backup files in the data directory (with
 * replication the segment server sidecar does this)
 */
export function buildBackupFilesContainer(cluster: FirebirdCluster, image: string): V1Container {
  return {
    name: 'backup-files',
    image,
    command: [AGENT_PATH, 'segment-server'],
    ports: [{ name: 'segments', containerPort: SEGMENT_PORT, protocol: 'TCP' }],
    livenessProbe: SEGMENT_SERVER_LIVENESS,
    env: [
      ...superuserClientEnv(cluster),
      { name: 'FILES_ONLY', value: 'true' },
      { name: 'DATABASE_PATH', value: `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}` },
      { name: 'SEGMENT_PORT', value: String(SEGMENT_PORT) },
      { name: 'POD_NAME', valueFrom: { fieldRef: { fieldPath: 'metadata.name' } } },
    ],
    volumeMounts: [
      { name: 'firebird-data', mountPath: FIREBIRD_DATA_DIR },
      { name: 'cluster-config', mountPath: OPERATOR_CONFIG_DIR, readOnly: true },
    ],
  };
}

/** Pod template annotation carrying the hash of the replication configuration */
export const REPLICATION_CONFIG_HASH_ANNOTATION = `${API_GROUP}/replication-config-hash`;

/** Replication entries of the cluster ConfigMap that are fixed for the pod's lifetime */
function replicationConfigData(cluster: FirebirdCluster): Record<string, string> {
  return {
    'replication.conf': buildReplicationConf(
      cluster,
      `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`,
      FIREBIRD_DATA_DIR,
    ),
    ...REPLICATION_SCRIPTS,
  };
}

/** Hash of replication.conf and the replication scripts (not the current primary) */
export function replicationConfigHash(cluster: FirebirdCluster): string {
  const data = replicationConfigData(cluster);
  const canonical = Object.keys(data).sort().map((key) => `${key}\0${data[key]}`).join('\0');
  return createHash('sha256').update(canonical).digest('hex').slice(0, 16);
}

/** Returns true when lag-aware read-only routing is active for the cluster */
export function readOnlyRoutingEnabled(cluster: FirebirdCluster): boolean {
  return Boolean(cluster.spec.replication?.enabled && cluster.spec.replication.readOnlyRouting?.enabled);
}

/**
 * Returns the pod selector for the primary (read-write) Service.
 * With replication, only the pod labelled as primary receives traffic (the operator keeps the
 * role label with or without read-only routing); without it every instance is a primary.
 */
export function primaryServiceSelector(cluster: FirebirdCluster): Record<string, string> {
  const labels = clusterLabels(cluster.metadata.name);
  return cluster.spec.replication?.enabled ? { ...labels, [ROLE_LABEL]: 'primary' } : labels;
}

/**
 * Returns the pod selector for the read-only `-replica` Service.
 * With replication, only pods marked read-routable receive read traffic: the replicas within the
 * lag limit with read-only routing, the ready replicas without it, and the primary when no
 * replica qualifies (utils/routing.ts). Without replication every instance.
 */
export function replicaServiceSelector(cluster: FirebirdCluster): Record<string, string> {
  const labels = clusterLabels(cluster.metadata.name);
  return cluster.spec.replication?.enabled ? { ...labels, [READ_ROUTABLE_LABEL]: 'true' } : labels;
}

/**
 * Builds the StatefulSet for a FirebirdCluster.
 */
export function buildStatefulSet(
  cluster: FirebirdCluster,
  options?: { superuserSecretHash?: string; replicas?: number }
): V1StatefulSet {
  const { name, namespace = 'default' } = cluster.metadata;
  const spec = cluster.spec;
  const image = clusterImage(cluster);
  const labels = clusterLabels(name);
  const storageClassName = spec.storage.storageClass;
  const secretHash = options?.superuserSecretHash ?? cluster.status?.superuserSecretHash;

  const env = [
    // SYSDBA password consumed by the official image entrypoint
    spec.superuserSecret
      ? {
          name: 'FIREBIRD_ROOT_PASSWORD',
          valueFrom: { secretKeyRef: { name: spec.superuserSecret.name, key: 'password' } },
        }
      : { name: 'FIREBIRD_ROOT_PASSWORD', value: 'masterkey' },
    // Credentials for client tools run inside the container (probes, kubectl exec)
    ...superuserClientEnv(cluster),
    // The entrypoint creates this database in FIREBIRD_DATA on first start
    { name: 'FIREBIRD_DATABASE', value: databaseName(cluster) },
    // firebird.conf settings are applied by the entrypoint from FIREBIRD_CONF_<key>;
    // changing them updates the pod template and rolls the pods
    ...Object.entries(firebirdConfSettings(cluster)).map(([key, value]) => ({
      name: `FIREBIRD_CONF_${key}`,
      value,
    })),
    // users survive restarts: the security database is on the instance volume
    { name: 'FIREBIRD_CONF_SecurityDatabase', value: SECURITY_DB_PATH },
    // Additional env vars from spec
    ...(spec.env ?? []),
  ];

  // Persistent security database, then bootstrap from a backup or another cluster, before the
  // replication init
  const initContainers: V1Container[] = [
    ...(spec.runAsFirebirdUser ? [buildFirebirdHomeInitContainer(image)] : []),
    buildSecurityDbInitContainer(image),
    ...buildBootstrapInitContainers(cluster),
  ];

  const replication = replicationEnabled(cluster)
    ? buildReplicationContainers(cluster, {
        image,
        databasePath: `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`,
        dataDir: FIREBIRD_DATA_DIR,
        credentials: superuserClientEnv(cluster),
      })
    : undefined;
  if (replication) initContainers.push(replication.initContainer);
  // the backup file server (or the replication sidecars) run the scripts in the cluster ConfigMap
  const usesConfigVolume = true;

  const containers = [
    {
      name: 'firebird',
      image,
      ports: [
        {
          name: 'firebird',
          containerPort: 3050,
          protocol: 'TCP',
        },
      ],
      env,
      // spec.envFrom: spec.env and the operator's variables take precedence (Kubernetes' order)
      ...(instanceEnvFrom(cluster) ? { envFrom: instanceEnvFrom(cluster) } : {}),
      resources: spec.resources,
      volumeMounts: [
        {
          name: 'firebird-data',
          mountPath: '/var/lib/firebird/data',
        },
        ...(spec.runAsFirebirdUser ? [{ name: FIREBIRD_HOME_VOLUME, mountPath: '/opt/firebird' }] : []),
        // written by the security-db-init container
        {
          name: 'firebird-data',
          mountPath: '/opt/firebird/databases.conf',
          subPath: 'system/databases.conf',
        },
        // bootstrap.initSql and initSqlRefs, run by the entrypoint when it creates the database
        // (with replication the replication init container creates it, utils/init-sql.ts)
        ...(initSqlVolume(cluster) && !replicationEnabled(cluster)
          ? [{ name: INIT_SQL_VOLUME, mountPath: ENTRYPOINT_INIT_DIR, readOnly: true }]
          : []),
        ...(replication?.mainMounts ?? []),
        // spec.projectedVolumeTemplate, read-only at /projected
        ...(projectedVolumeMount(cluster) ? [projectedVolumeMount(cluster)!] : []),
        // the sort and temporary files (ephemeralVolumesSizeLimit, ephemeralVolumeSource)
        ...(tempVolumeMount(cluster) ? [tempVolumeMount(cluster)!] : []),
      ],
      // ready only while the local server answers the service manager and the database is not
      // shut down, so a fenced instance leaves the Services (see utils/fencing.ts); timings,
      // the startup probe and the smart shutdown from the spec (utils/lifecycle.ts)
      ...instanceProbes(cluster, ['/bin/sh', '-c', databaseOnlineCheck(`${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`)]),
      ...(smartShutdownLifecycle(cluster, `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`)
        ? { lifecycle: smartShutdownLifecycle(cluster, `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`) }
        : {}),
    },
    ...(spec.monitoring?.exporter?.enabled
      ? [
          {
            name: 'firebird-exporter',
            image: spec.monitoring.exporter.image ?? 'prom/firebird-exporter:latest',
            ports: [
              {
                name: 'metrics',
                containerPort: spec.monitoring.exporter.port ?? 9108,
                protocol: 'TCP',
              },
            ],
            ...(spec.monitoring.exporter.resources ? { resources: spec.monitoring.exporter.resources } : {}),
            ...(spec.monitoring.exporter.env ? { env: spec.monitoring.exporter.env } : {}),
          },
        ]
      : []),
    // monitoring.customQueriesConfigMap / customQueriesSecret (utils/custom-queries.ts)
    ...(customQueriesEnabled(cluster)
      ? [
          buildMetricsExporterContainer(cluster, {
            image,
            databasePath: `${FIREBIRD_DATA_DIR}/${databaseName(cluster)}`,
            credentials: superuserClientEnv(cluster),
          })!,
        ]
      : []),
    ...(replication?.sidecars ?? [buildBackupFilesContainer(cluster, image)]),
    // a replica cluster following its source: the segments come from the source's journal archive
    ...(replication && replicaClusterFollowing(cluster) ? [buildArchiveFollowerContainer(cluster)] : []),
  ];

  const volumes = [
    ...(spec.runAsFirebirdUser ? [{ name: FIREBIRD_HOME_VOLUME, emptyDir: {} }] : []),
    { name: PENDING_DROPS_VOLUME, configMap: { name: pendingDropsConfigMapName(name), optional: true } },
    ...bootstrapVolumes(cluster),
    // the archive follower's SSE-C key
    ...(replication && replicaClusterFollowing(cluster) ? s3ClientVolumes(replicaJournalOf(cluster)!, 'follow') : []),
    ...(initSqlVolume(cluster) ? [initSqlVolume(cluster)!] : []),
    ...(projectedVolume(cluster) ? [projectedVolume(cluster)!] : []),
    ...(tempVolume(cluster) ? [tempVolume(cluster)!] : []),
    ...(customQueriesVolume(cluster) ? [customQueriesVolume(cluster)!] : []),
    ...(usesConfigVolume
      ? [
          {
            name: 'cluster-config',
            configMap: {
              name: `${name}-config`,
            },
          },
        ]
      : []),
  ];

  const secured = (c: V1Container): V1Container => ({ ...c, securityContext: instanceSecurityContext(cluster) });
  const statefulSet: V1StatefulSet = {
    apiVersion: 'apps/v1',
    kind: 'StatefulSet',
    metadata: inheritMetadata(cluster, {
      name,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    }),
    spec: {
      // Must reference the headless service for stable pod DNS
      serviceName: `${name}-headless`,
      // Hibernation scales to zero pods while keeping the PVCs; a scale-down that would remove the
      // primary keeps more until the switchover away from it is done (utils/scaling.ts)
      replicas: spec.hibernated ? 0 : options?.replicas ?? spec.instances,
      // with replication the operator restarts outdated pods itself, replicas first and the
      // primary last (utils/rolling-update.ts)
      // the operator rolls the pods (utils/rolling-update.ts)
      updateStrategy: { type: 'OnDelete' },
      // Pods are (re)created independently: with OrderedReady, a deleted pod is not recreated
      // while a lower ordinal is not ready, e.g. a promoted replica behind the failed primary it
      // replaces, which waits for a seed from it
      podManagementPolicy: 'Parallel',
      selector: {
        matchLabels: labels,
      },
      template: {
        metadata: inheritMetadata(cluster, {
          labels: { ...labels, ...bootstrapPodLabels(cluster) },
          annotations: {
            ...(secretHash ? { 'firebird.cloudnative-firebird.io/superuser-secret-hash': secretHash } : {}),
            // replication.conf is mounted via subPath, which does not follow ConfigMap
            // updates; hashing it into the template rolls the pods when it changes (the scripts
            // are read once at start, too); the agent's binary comes with the operator image
            ...(replication ? { [REPLICATION_CONFIG_HASH_ANNOTATION]: replicationConfigHash(cluster) } : {}),
          },
        }),
        // segment TLS: the proxy sidecar, the certificates, the segment server on localhost;
        // the primary Lease: its holder sidecar and token
        // the pull policy last, for the sidecars too
        // the Rust agent's binary, for clusters that opted in (utils/agent.ts)
        spec: withPodPullPolicy(cluster, withAgent(withSegmentTls(cluster, withPrimaryLease(cluster, {
          ...clusterPodSettings(cluster),
          ...terminationGracePeriod(cluster),
          securityContext: instancePodSecurityContext(cluster),
          ...(initContainers.length > 0 ? { initContainers: initContainers.map(secured) } : {}),
          ...(spec.nodeSelector ? { nodeSelector: spec.nodeSelector } : {}),
          ...(instanceAffinity(cluster) ? { affinity: instanceAffinity(cluster) } : {}),
          ...(spec.tolerations ? { tolerations: spec.tolerations } : {}),
          ...(instanceTopologySpreadConstraints(cluster)
            ? { topologySpreadConstraints: instanceTopologySpreadConstraints(cluster) }
            : {}),
          containers: containers.map(secured),
          ...(volumes.length > 0 ? { volumes } : {}),
        }, superuserClientEnv(cluster)), true))),
      },
      volumeClaimTemplates: [
        {
          metadata: inheritMetadata(cluster, {
            name: 'firebird-data',
            labels,
          }),
          spec: {
            accessModes: ['ReadWriteOnce'],
            ...(storageClassName ? { storageClassName } : {}),
            resources: {
              requests: {
                storage: spec.storage.size,
              },
            },
          },
        },
      ],
    },
  };

  return statefulSet;
}

/**
 * Builds the primary Service for a FirebirdCluster.
 * This is the read-write service that clients connect to.
 */
export function buildService(cluster: FirebirdCluster): V1Service {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);

  const service: V1Service = {
    apiVersion: 'v1',
    kind: 'Service',
    metadata: {
      name,
      namespace,
      labels,
      ...(cluster.spec.serviceAnnotations ? { annotations: cluster.spec.serviceAnnotations } : {}),
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      type: cluster.spec.serviceType ?? 'ClusterIP',
      selector: primaryServiceSelector(cluster),
      ports: [
        {
          name: 'firebird',
          port: 3050,
          targetPort: 3050,
          protocol: 'TCP',
        },
      ],
    },
  };

  return { ...service, metadata: inheritMetadata(cluster, service.metadata) };
}

/**
 * Builds the headless Service used by the StatefulSet for pod DNS discovery.
 */
export function buildHeadlessService(cluster: FirebirdCluster): V1Service {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);

  const service: V1Service = {
    apiVersion: 'v1',
    kind: 'Service',
    metadata: {
      name: `${name}-headless`,
      namespace,
      labels,
      annotations: {
        'service.alpha.kubernetes.io/tolerate-unready-endpoints': 'true',
      },
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      clusterIP: 'None',
      publishNotReadyAddresses: true,
      selector: labels,
      ports: [
        {
          name: 'firebird',
          port: 3050,
          targetPort: 3050,
          protocol: 'TCP',
        },
      ],
    },
  };

  return { ...service, metadata: inheritMetadata(cluster, service.metadata) };
}

/**
 * Builds the read-replica Service for a FirebirdCluster with replication enabled.
 * This service provides a dedicated endpoint for read-replica connections,
 * allowing clients to route read-only traffic separately from write traffic.
 * Without `replication.readOnlyRouting` the service selects every cluster pod.
 * With it enabled, only ready replicas within the replication lag threshold
 * (labelled read-routable by the operator) are selected.
 */
export function buildReplicaService(cluster: FirebirdCluster): V1Service {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);

  const service: V1Service = {
    apiVersion: 'v1',
    kind: 'Service',
    metadata: {
      name: `${name}-replica`,
      namespace,
      labels: {
        ...labels,
        'app.kubernetes.io/component': 'database-replica',
      },
      ...(cluster.spec.serviceAnnotations ? { annotations: cluster.spec.serviceAnnotations } : {}),
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      type: cluster.spec.serviceType ?? 'ClusterIP',
      selector: replicaServiceSelector(cluster),
      ports: [
        {
          name: 'firebird',
          port: 3050,
          targetPort: 3050,
          protocol: 'TCP',
        },
      ],
    },
  };

  return { ...service, metadata: inheritMetadata(cluster, service.metadata) };
}

/**
 * Checks if two StatefulSet specs are semantically equal
 * (ignoring server-set fields like resourceVersion).
 */
export function statefulSetNeedsUpdate(existing: V1StatefulSet, desired: V1StatefulSet): boolean {
  return statefulSetUpdateReason(existing, desired) !== undefined;
}

/** Container resources with their quantities by value (the API server writes them in canonical form) */
function resourcesByValue(resources: V1Container['resources']): unknown {
  const byValue = (list?: Record<string, string>) =>
    Object.fromEntries(Object.entries(list ?? {}).map(([k, v]) => [k, parseQuantity(String(v)) ?? v]));
  return { limits: byValue(resources?.limits), requests: byValue(resources?.requests), claims: resources?.claims ?? [] };
}

/**
 * The first difference that needs the StatefulSet updated (logged with the update), undefined
 * when it is current. The existing StatefulSet is as the client reads it from the API server:
 * its objects' keys in the client's order (alphabetical), the server's defaults filled in (empty
 * resources, a field reference's apiVersion, probe timings): objects are compared whatever their
 * key order, and only what the operator sets where the server adds defaults.
 */
export function statefulSetUpdateReason(
  existing: V1StatefulSet,
  desired: V1StatefulSet,
): string | undefined {
  const existingSpec = existing.spec;
  const desiredSpec = desired.spec;

  if (!existingSpec || !desiredSpec) return 'spec';

  if (existingSpec.replicas !== desiredSpec.replicas) return 'replicas';
  if ((existingSpec.updateStrategy?.type ?? 'RollingUpdate') !== (desiredSpec.updateStrategy?.type ?? 'RollingUpdate')) {
    return 'updateStrategy';
  }
  // Only operator-set annotations are compared; others (e.g. kubectl restartedAt) are kept
  const existingAnnotations = existingSpec.template?.metadata?.annotations ?? {};
  const desiredAnnotations = desiredSpec.template?.metadata?.annotations ?? {};
  const annotation = Object.entries(desiredAnnotations).find(([key, value]) => existingAnnotations[key] !== value);
  if (annotation) return `template annotation ${annotation[0]}`;

  const existingPodSpec = existingSpec.template?.spec;
  const desiredPodSpec = desiredSpec.template?.spec;
  if (!existingPodSpec || !desiredPodSpec) return 'template.spec';

  if ((existingPodSpec.serviceAccountName ?? 'default') !== (desiredPodSpec.serviceAccountName ?? 'default')) return 'serviceAccountName';
  if ((existingPodSpec.priorityClassName ?? '') !== (desiredPodSpec.priorityClassName ?? '')) return 'priorityClassName';
  if ((existingPodSpec.schedulerName ?? 'default-scheduler') !== (desiredPodSpec.schedulerName ?? 'default-scheduler')) return 'schedulerName';
  if (canonicalJson(existingPodSpec.imagePullSecrets ?? []) !== canonicalJson(desiredPodSpec.imagePullSecrets ?? [])) return 'imagePullSecrets';
  // the API server defaults the pull policy, so it is compared where the cluster sets one
  const pullPolicies = (spec: V1PodSpec) => [...(spec.initContainers ?? []), ...(spec.containers ?? [])].map((c) => c.imagePullPolicy);
  const existingPolicies = pullPolicies(existingPodSpec);
  if (pullPolicies(desiredPodSpec).some((policy, i) => policy !== undefined && existingPolicies[i] !== policy)) return 'imagePullPolicy';
  // labels the operator or inheritedMetadata adds (others, and inherited ones removed since, are kept)
  const existingLabels = existingSpec.template?.metadata?.labels ?? {};
  const label = Object.entries(desiredSpec.template?.metadata?.labels ?? {}).find(([key, value]) => existingLabels[key] !== value);
  if (label) return `template label ${label[0]}`;
  if (canonicalJson(existingPodSpec.securityContext ?? {}) !== canonicalJson(desiredPodSpec.securityContext ?? {})) return 'securityContext';
  const securityContexts = (spec: V1PodSpec) =>
    canonicalJson([...(spec.initContainers ?? []), ...(spec.containers ?? [])].map((c) => c.securityContext ?? {}));
  if (securityContexts(existingPodSpec) !== securityContexts(desiredPodSpec)) return 'container securityContext';
  // scheduling: the API server returns objects with its own key order
  if (canonicalJson(existingPodSpec.nodeSelector) !== canonicalJson(desiredPodSpec.nodeSelector)) return 'nodeSelector';
  if (canonicalJson(existingPodSpec.affinity) !== canonicalJson(desiredPodSpec.affinity)) return 'affinity';
  if (canonicalJson(existingPodSpec.tolerations) !== canonicalJson(desiredPodSpec.tolerations)) return 'tolerations';
  if (canonicalJson(existingPodSpec.topologySpreadConstraints) !== canonicalJson(desiredPodSpec.topologySpreadConstraints)) {
    return 'topologySpreadConstraints';
  }

  const names = (list?: Array<{ name: string }>) => (list ?? []).map((c) => c.name).join(',');
  if (names(existingPodSpec.containers) !== names(desiredPodSpec.containers)) return 'containers';
  if (names(existingPodSpec.initContainers) !== names(desiredPodSpec.initContainers)) return 'initContainers';

  const existingContainer = existingPodSpec.containers?.[0];
  const desiredContainer = desiredPodSpec.containers?.[0];

  if (!existingContainer || !desiredContainer) return 'containers';
  if (existingContainer.image !== desiredContainer.image) return 'image';
  // unset resources are read back as empty ones
  if (canonicalJson(resourcesByValue(existingContainer.resources)) !== canonicalJson(resourcesByValue(desiredContainer.resources))) {
    return 'resources';
  }
  // what each variable sets (the API server defaults a field reference's apiVersion)
  if (!setFieldsMatch(desiredContainer.env ?? [], existingContainer.env ?? [])) return 'env';
  if (canonicalJson(existingContainer.envFrom ?? []) !== canonicalJson(desiredContainer.envFrom ?? [])) return 'envFrom';
  // spec.projectedVolumeTemplate: its sources (the API server defaults the mode when unset)
  const projected = (spec: V1PodSpec) => spec.volumes?.find((v) => v.name === PROJECTED_VOLUME)?.projected;
  const existingProjected = projected(existingPodSpec);
  const desiredProjected = projected(desiredPodSpec);
  if (!existingProjected !== !desiredProjected) return 'projectedVolumeTemplate';
  if (existingProjected && desiredProjected) {
    // what the spec sets must match: the API server adds defaults (a token's expirationSeconds,
    // a field reference's apiVersion)
    if (!setFieldsMatch(desiredProjected.sources ?? [], existingProjected.sources ?? [])) return 'projectedVolumeTemplate';
    if (desiredProjected.defaultMode !== undefined && existingProjected.defaultMode !== desiredProjected.defaultMode) {
      return 'projectedVolumeTemplate';
    }
  }
  // the temporary volume (its kind and size; the API server defaults a claim template's fields)
  const temp = (spec: V1PodSpec) => spec.volumes?.find((v) => v.name === TEMP_VOLUME);
  const existingTemp = temp(existingPodSpec);
  const desiredTemp = temp(desiredPodSpec);
  if (!existingTemp !== !desiredTemp) return 'temporary volume';
  if (existingTemp && desiredTemp) {
    if (!existingTemp.emptyDir !== !desiredTemp.emptyDir) return 'temporary volume';
    // quantities by value: the API server writes them in canonical form (2048Mi as 2Gi)
    if (!setFieldsMatch(quantitiesByValue(desiredTemp.emptyDir ?? {}), quantitiesByValue(existingTemp.emptyDir ?? {}))) return 'temporary volume';
    if (!setFieldsMatch(quantitiesByValue(desiredTemp.ephemeral ?? {}), quantitiesByValue(existingTemp.ephemeral ?? {}))) return 'temporary volume';
  }
  // the API server defaults other probe fields, so the command and the fields the operator sets are compared
  if (
    JSON.stringify(existingContainer.readinessProbe?.exec?.command) !==
    JSON.stringify(desiredContainer.readinessProbe?.exec?.command)
  ) {
    return 'readinessProbe';
  }
  // a TCP check before v0.196.0, a service manager round trip since
  if (canonicalJson(existingContainer.livenessProbe?.exec ?? null) !== canonicalJson(desiredContainer.livenessProbe?.exec ?? null)) {
    return 'livenessProbe';
  }
  for (const probe of ['livenessProbe', 'readinessProbe', 'startupProbe'] as const) {
    const wanted = desiredContainer[probe];
    const current = existingContainer[probe];
    if (!wanted !== !current) return probe;
    if (wanted && current && PROBE_TIMINGS.some((field) => wanted[field] !== undefined && current[field] !== wanted[field])) return probe;
  }
  if (canonicalJson(existingContainer.lifecycle?.preStop ?? null) !== canonicalJson(desiredContainer.lifecycle?.preStop ?? null)) return 'preStop';
  if ((existingPodSpec.terminationGracePeriodSeconds ?? 30) !== (desiredPodSpec.terminationGracePeriodSeconds ?? 30)) {
    return 'terminationGracePeriodSeconds';
  }

  // every container and volume, by what the operator sets in them (the API server adds defaults:
  // a port's protocol, a volume's defaultMode, a field reference's apiVersion; quantities by
  // value): e.g. segment TLS changes only the sidecars' variables and mounts and the volumes
  const withoutResources = (c: V1Container) => ({ ...c, resources: undefined });
  for (const kind of ['initContainers', 'containers'] as const) {
    const existingContainers = existingPodSpec[kind] ?? [];
    for (const [i, wanted] of (desiredPodSpec[kind] ?? []).entries()) {
      const current = existingContainers[i];
      if (!setFieldsMatch(quantitiesByValue(withoutResources(wanted)), quantitiesByValue(withoutResources(current)))) {
        return `container ${wanted.name}`;
      }
      if (canonicalJson(resourcesByValue(current.resources)) !== canonicalJson(resourcesByValue(wanted.resources))) {
        return `container ${wanted.name} resources`;
      }
    }
  }
  if (names(existingPodSpec.volumes) !== names(desiredPodSpec.volumes)) return 'volumes';
  const existingVolumes = existingPodSpec.volumes ?? [];
  for (const [i, wanted] of (desiredPodSpec.volumes ?? []).entries()) {
    if (!setFieldsMatch(quantitiesByValue(wanted), quantitiesByValue(existingVolumes[i]))) return `volume ${wanted.name}`;
  }

  return undefined;
}

/** Probe fields the operator sets (the API server defaults the others) */
const PROBE_TIMINGS = ['initialDelaySeconds', 'periodSeconds', 'timeoutSeconds', 'failureThreshold', 'successThreshold'] as const;

/** Namespace the operator runs in (OPERATOR_NAMESPACE, from the downward API) */
export function operatorNamespace(): string {
  return process.env.OPERATOR_NAMESPACE || 'cloudnative-firebird-system';
}

/** User and group of the firebird account in the official image */
export const FIREBIRD_UID = 84;

/**
 * Capabilities the instance containers keep: the official image runs the server as root, which
 * needs DAC_OVERRIDE for its firebird-owned lock directory; the init scripts chown files (CHOWN,
 * FOWNER). Everything else is dropped.
 */
export const INSTANCE_CAPABILITIES = ['CHOWN', 'DAC_OVERRIDE', 'FOWNER'];

const plainObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

/**
 * `desired` with null for every key `existing` has and `desired` lacks, at every object level
 * (arrays are replaced whole): a JSON merge patch only removes keys sent as null
 */
export function withRemovals(existing: unknown, desired: unknown): unknown {
  if (!plainObject(existing) || !plainObject(desired)) return desired;
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(desired)) result[key] = withRemovals(existing[key], value);
  for (const key of Object.keys(existing)) if (!(key in desired)) result[key] = null;
  return result;
}

/** Scheduling fields of the instance pod template a StatefulSet update replaces rather than merges */
const SCHEDULING_FIELDS = ['affinity', 'nodeSelector', 'tolerations', 'topologySpreadConstraints', 'priorityClassName', 'schedulerName', 'imagePullSecrets', 'terminationGracePeriodSeconds'] as const;

/**
 * The StatefulSet merge patch body: the scheduling fields of the pod template as desired, with what
 * the existing template has beyond them removed (e.g. a required anti-affinity turned preferred)
 */
export function statefulSetPatchBody(existing: V1StatefulSet, desired: V1StatefulSet): V1StatefulSet {
  const existingPod = existing.spec?.template?.spec;
  const desiredPod = desired.spec?.template?.spec;
  if (!existingPod || !desiredPod || !desired.spec) return desired;
  const pod: Record<string, unknown> = { ...desiredPod };
  for (const field of SCHEDULING_FIELDS) {
    if (desiredPod[field] === undefined) {
      if (existingPod[field] !== undefined) pod[field] = null;
    } else {
      pod[field] = withRemovals(existingPod[field], desiredPod[field]);
    }
  }
  return { ...desired, spec: { ...desired.spec, template: { ...desired.spec.template, spec: pod as unknown as V1PodSpec } } };
}

/** A copy with the quantities of sizeLimit and storage fields as byte counts, to compare them by value */
export function quantitiesByValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(quantitiesByValue);
  if (value === null || typeof value !== 'object') return value;
  return Object.fromEntries(
    Object.entries(value as Record<string, unknown>).map(([k, v]) => [
      k,
      (k === 'sizeLimit' || k === 'storage') && typeof v === 'string' ? (parseQuantity(v) ?? v) : quantitiesByValue(v),
    ]),
  );
}

/**
 * Whether every field desired sets has that value in existing (which may have more, e.g. API
 * server defaults); lists match element by element and in length
 */
export function setFieldsMatch(desired: unknown, existing: unknown): boolean {
  if (Array.isArray(desired)) {
    return Array.isArray(existing) && existing.length === desired.length && desired.every((d, i) => setFieldsMatch(d, existing[i]));
  }
  if (desired !== null && typeof desired === 'object') {
    if (existing === null || typeof existing !== 'object' || Array.isArray(existing)) return false;
    return Object.entries(desired as Record<string, unknown>).every(
      ([k, v]) => v === undefined || setFieldsMatch(v, (existing as Record<string, unknown>)[k]),
    );
  }
  return desired === existing;
}

/** JSON with object keys sorted at every level, to compare objects whatever their key order */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(value, (_key, v: unknown) =>
    v && typeof v === 'object' && !Array.isArray(v)
      ? Object.fromEntries(Object.entries(v as Record<string, unknown>).sort(([a], [b]) => a.localeCompare(b)))
      : v,
  );
}

/** Pod security context of the instance pods: defaults, overridden by spec.podSecurityContext */
export function instancePodSecurityContext(cluster: FirebirdCluster): V1PodSecurityContext {
  const defaults: V1PodSecurityContext = cluster.spec.runAsFirebirdUser
    ? { runAsNonRoot: true, runAsUser: FIREBIRD_UID, runAsGroup: FIREBIRD_UID, fsGroup: FIREBIRD_UID }
    : { fsGroup: 999 };
  return { ...defaults, seccompProfile: { type: 'RuntimeDefault' }, ...(cluster.spec.podSecurityContext ?? {}) };
}

/** Security context of every instance container: defaults, overridden by spec.securityContext */
export function instanceSecurityContext(cluster: FirebirdCluster): V1SecurityContext {
  return {
    allowPrivilegeEscalation: false,
    // as the firebird user nothing needs a capability (runAsFirebirdUser)
    capabilities: cluster.spec.runAsFirebirdUser ? { drop: ['ALL'] } : { drop: ['ALL'], add: [...INSTANCE_CAPABILITIES] },
    ...(cluster.spec.securityContext ?? {}),
  };
}

/** Writable copy of the image's /opt/firebird (runAsFirebirdUser): see buildFirebirdHomeInitContainer */
export const FIREBIRD_HOME_VOLUME = 'firebird-home';

/**
 * runAsFirebirdUser: the image entrypoint applies FIREBIRD_CONF_* settings by editing
 * /opt/firebird/firebird.conf, which only root may write. The first init container copies
 * /opt/firebird (about 45 MB; the few root-only files are not needed) into an emptyDir that the
 * Firebird container mounts at /opt/firebird.
 */
export function buildFirebirdHomeInitContainer(image: string): V1Container {
  return {
    name: 'firebird-home',
    image,
    command: ['/bin/sh', '-c'],
    args: [
      'cp -a /opt/firebird/. /firebird-home/ 2>/dev/null; ' +
        '[ -x /firebird-home/bin/firebird ] && [ -f /firebird-home/firebird.conf ] || ' +
        '{ echo "could not copy /opt/firebird" >&2; exit 1; }; echo "writable copy of /opt/firebird ready"',
    ],
    volumeMounts: [{ name: FIREBIRD_HOME_VOLUME, mountPath: '/firebird-home' }],
  };
}

/**
 * Pod spec of an operator Job (backup, restore, archive, maintenance, fencing, switchover, users).
 * The Jobs only use client tools over the network, so they meet the "restricted" Pod Security
 * Standard: non-root (the image's firebird user), no privilege escalation, no capabilities,
 * RuntimeDefault seccomp. They run with the cluster's service account.
 */
export function jobPodSpec<T extends V1PodSpec>(cluster: FirebirdCluster, podSpec: T): T {
  const container = (c: V1Container): V1Container => ({
    ...c,
    securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ['ALL'] }, ...(c.securityContext ?? {}) },
  });
  // segment TLS: Jobs reach the segment servers through the proxy's client side; the agent's
  // programs instead of the Perl scripts, for clusters that run it (the pull policy last, for the
  // proxy and the agent's installer too)
  return withPodPullPolicy(cluster, withAgentInJob(withSegmentTls(cluster, {
    ...podSpec,
    ...clusterPodSettings(cluster),
    securityContext: {
      runAsNonRoot: true,
      runAsUser: FIREBIRD_UID,
      runAsGroup: FIREBIRD_UID,
      seccompProfile: { type: 'RuntimeDefault' },
      ...(podSpec.securityContext ?? {}),
    },
    containers: podSpec.containers.map(container),
    ...(podSpec.initContainers ? { initContainers: podSpec.initContainers.map(container) } : {}),
  }, false)));
}

/** Annotation carrying the hash of an operator-managed CronJob's job template */
export const JOB_TEMPLATE_HASH_ANNOTATION = `${API_GROUP}/job-template-hash`;

/**
 * Stamps a CronJob with the hash of its job template, so that any template change (init
 * containers, env) is detected without comparing against server-side defaults.
 */
export function withTemplateHash(cronJob: V1CronJob): V1CronJob {
  const hash = createHash('sha256')
    .update(JSON.stringify(cronJob.spec?.jobTemplate ?? {}))
    .digest('hex')
    .slice(0, 16);
  cronJob.metadata = {
    ...cronJob.metadata,
    annotations: { ...(cronJob.metadata?.annotations ?? {}), [JOB_TEMPLATE_HASH_ANNOTATION]: hash },
  };
  return cronJob;
}

/**
 * Checks if a CronJob needs updating (schedule, suspension, job template or image change).
 */
export function cronJobNeedsUpdate(existing: V1CronJob, desired: V1CronJob): boolean {
  const existingSpec = existing.spec;
  const desiredSpec = desired.spec;

  if (!existingSpec || !desiredSpec) return true;
  if (existingSpec.schedule !== desiredSpec.schedule) return true;
  if (Boolean(existingSpec.suspend) !== Boolean(desiredSpec.suspend)) return true;
  const desiredHash = desired.metadata?.annotations?.[JOB_TEMPLATE_HASH_ANNOTATION];
  if (desiredHash && existing.metadata?.annotations?.[JOB_TEMPLATE_HASH_ANNOTATION] !== desiredHash) return true;

  const existingContainer = existingSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];
  const desiredContainer = desiredSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];

  if (!existingContainer || !desiredContainer) return true;
  if (existingContainer.image !== desiredContainer.image) return true;
  if (JSON.stringify(existingContainer.args) !== JSON.stringify(desiredContainer.args)) return true;

  return false;
}

/**
 * Builds the Prometheus PodMonitor custom object for a FirebirdCluster.
 */
export function buildPodMonitor(cluster: FirebirdCluster): Record<string, unknown> {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);
  const exporterEnabled = cluster.spec.monitoring?.exporter?.enabled;

  const podMetricsEndpoints = [
    ...(exporterEnabled
      ? [
          {
            port: 'metrics',
            path: '/metrics',
            interval: '30s',
          },
        ]
      : customQueriesEnabled(cluster)
        ? []
        : [
            {
              port: 'firebird',
              path: '/metrics',
              interval: '30s',
            },
          ]),
    // the custom queries' metrics exporter sidecar
    ...(customQueriesEnabled(cluster) ? [{ port: METRICS_EXPORTER_PORT_NAME, path: '/metrics', interval: '30s' }] : []),
  ].map((endpoint) => ({
    ...endpoint,
    // CloudNativePG's podMonitorRelabelings / podMonitorMetricRelabelings, on every endpoint
    ...(cluster.spec.monitoring?.podMonitorRelabelings?.length ? { relabelings: cluster.spec.monitoring.podMonitorRelabelings } : {}),
    ...(cluster.spec.monitoring?.podMonitorMetricRelabelings?.length ? { metricRelabelings: cluster.spec.monitoring.podMonitorMetricRelabelings } : {}),
  }));

  return {
    apiVersion: 'monitoring.coreos.com/v1',
    kind: 'PodMonitor',
    metadata: {
      name: `${name}-podmonitor`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      selector: {
        matchLabels: labels,
      },
      podMetricsEndpoints,
    },
  };
}

/**
 * Builds the primary leader Lease resource for HA failover and election.
 */
/**
 * The owner and labels that adopt the cluster's Lease, or undefined when the cluster owns it
 * already. A cluster deleted with orphan propagation (or restored by a backup tool) leaves its
 * Lease without an owner, or with the deleted cluster's, for which the garbage collector would
 * delete it later; a cluster recreated under the same name finds it. Its holder stays: the operator
 * takes it as the primary, the instance whose volume held the primary's database.
 */
export function leaseAdoption(
  lease: V1Lease,
  cluster: FirebirdCluster,
): { ownerReferences: NonNullable<V1Lease['metadata']>['ownerReferences']; labels: Record<string, string> } | undefined {
  const uid = cluster.metadata.uid;
  if (!uid) return undefined;
  const refs = lease.metadata?.ownerReferences ?? [];
  if (refs.some((r) => r.kind === RESOURCE_KIND && r.uid === uid)) return undefined;
  const owner = buildLease(cluster).metadata!.ownerReferences![0];
  return {
    // another cluster's (the deleted one's) goes, and any other controller: an object has one
    ownerReferences: [...refs.filter((r) => r.kind !== RESOURCE_KIND && !r.controller), owner],
    labels: { ...(lease.metadata?.labels ?? {}), ...clusterLabels(cluster.metadata.name) },
  };
}

/**
 * The desired object for a merge patch of an existing one, without owner references: an update
 * never sets an owner. Only the adoption of a deleted cluster's leftovers (leftoverAdoption) gives
 * an object one, after checking that the cluster still exists. A reconcile that read the object
 * while the deleted cluster still owned it would otherwise put that owner back after orphan
 * propagation removed it (a merge patch sets the whole list), and the garbage collector would
 * delete the object.
 */
export function withoutOwners<T extends { metadata?: { ownerReferences?: V1OwnerReference[] } }>(desired: T): T {
  return { ...desired, metadata: { ...desired.metadata, ownerReferences: undefined } };
}

/**
 * The owner references a leftover of a deleted cluster of the same name takes when the recreated
 * cluster adopts it (the StatefulSet, Services, ConfigMaps, Secrets, PodDisruptionBudget,
 * NetworkPolicy, CronJobs, Role and RoleBinding the operator made: its labels say so). Undefined
 * when it needs none: the cluster owns it already, or another controller does (a Job of a
 * backup, the StatefulSet's pods). Volumes are never adopted: the StatefulSet's claims keep no
 * owner, so deleting a cluster never deletes its data.
 */
export function leftoverAdoption(
  metadata: { labels?: Record<string, string>; ownerReferences?: V1OwnerReference[] } | undefined,
  cluster: FirebirdCluster,
): V1OwnerReference[] | undefined {
  const uid = cluster.metadata.uid;
  if (!uid || !metadata) return undefined;
  const labels = metadata.labels ?? {};
  if (labels[CLUSTER_LABEL] !== cluster.metadata.name || labels['app.kubernetes.io/managed-by'] !== 'cloudnative-firebird-operator') return undefined;
  const refs = metadata.ownerReferences ?? [];
  if (refs.some((r) => r.kind === RESOURCE_KIND && r.uid === uid)) return undefined;
  if (refs.some((r) => r.controller && r.kind !== RESOURCE_KIND)) return undefined;
  const owner = buildLease(cluster).metadata!.ownerReferences![0];
  return [...refs.filter((r) => r.kind !== RESOURCE_KIND && !r.controller), owner];
}

export function buildLease(cluster: FirebirdCluster): V1Lease {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);

  return {
    apiVersion: 'coordination.k8s.io/v1',
    kind: 'Lease',
    metadata: {
      name: `${name}-lease`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      holderIdentity: `${name}-0`,
      leaseDurationSeconds: 15,
      // Lease times are MicroTime (6 fractional digits); a plain Date serializes
      // with milliseconds and is rejected by the API server
      renewTime: new V1MicroTime(),
    },
  };
}

/**
 * Builds the PodDisruptionBudget for a FirebirdCluster (when instances > 1).
 */
export function buildPodDisruptionBudget(cluster: FirebirdCluster): V1PodDisruptionBudget {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);

  const pdb: V1PodDisruptionBudget = {
    apiVersion: 'policy/v1',
    kind: 'PodDisruptionBudget',
    metadata: {
      name: `${name}-pdb`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      minAvailable: 1,
      selector: {
        matchLabels: labels,
      },
    },
  };

  return { ...pdb, metadata: inheritMetadata(cluster, pdb.metadata) };
}

/**
 * Checks if a PodDisruptionBudget needs updating.
 */
export function podDisruptionBudgetNeedsUpdate(
  existing: V1PodDisruptionBudget,
  desired: V1PodDisruptionBudget,
): boolean {
  const existingSpec = existing.spec;
  const desiredSpec = desired.spec;

  if (!existingSpec || !desiredSpec) return true;
  if (existingSpec.minAvailable !== desiredSpec.minAvailable) return true;

  return false;
}

/**
 * Builds the ConfigMap for custom firebird.conf settings or bootstrap init.sql.
 */
export function buildConfigMap(
  cluster: FirebirdCluster,
  options?: {
    primaryPod?: string;
    seedSourcePods?: string[];
    /** IP addresses of the instance pods (the isolation check, when cluster DNS fails) */
    peerAddresses?: string[];
    reseed?: Record<string, string>;
    promote?: Record<string, string>;
    demote?: Record<string, string>;
  },
): V1ConfigMap | null {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);
  const data: Record<string, string> = {};

  const settings = firebirdConfSettings(cluster);

  // Informational copy of the effective settings; they are applied via FIREBIRD_CONF_* env vars
  if (Object.keys(settings).length > 0) {
    const lines = Object.entries(settings).map(([key, val]) => `${key} = ${val}`);
    data['firebird.conf'] = lines.join('\n') + '\n';
  }

  if (cluster.spec.bootstrap?.initSql) {
    data['init.sql'] = cluster.spec.bootstrap.initSql;
  }

  if (replicationEnabled(cluster)) {
    Object.assign(data, replicationConfigData(cluster));
    // the declarative databases the instances replicate (the agent's REPLICATED_DATABASES_FILE)
    if (replicatedDatabasesWired(cluster)) {
      data[REPLICATED_DATABASES_KEY] = replicatedDatabaseFiles(cluster).map((file) => `${file}\n`).join('');
    }
    // Read by the replica seeding step and the segment puller on every poll, so it follows
    // the operator's view of the current primary without restarting pods
    data[PRIMARY_KEY] = instanceHost(cluster, options?.primaryPod ?? `${name}-0`);
    // Ready replicas that can serve seed copies without locking the primary
    data[SEED_SOURCES_KEY] = (options?.seedSourcePods ?? []).map((pod) => `${instanceHost(cluster, pod)}\n`).join('');
    // read by the isolation check without DNS: the current addresses of the instances, so a peer
    // that restarted with a new address while DNS was down still counts
    data[PEER_ADDRESSES_KEY] = (options?.peerAddresses ?? []).map((ip) => `${ip}\n`).join('');
    // Replicas to re-seed; always present so that a merge patch clears finished requests
    const directives = (entries: Record<string, string> = {}) =>
      Object.keys(entries)
        .sort()
        .map((pod) => `${pod} ${entries[pod]}\n`)
        .join('');
    data[RESEED_KEY] = directives(options?.reseed);
    // planned switchover (always present, like reseed)
    data[PROMOTE_KEY] = directives(options?.promote);
    data[DEMOTE_KEY] = directives(options?.demote);
  }
  Object.assign(data, JOB_SCRIPTS);

  if (Object.keys(data).length === 0) return null;

  return {
    apiVersion: 'v1',
    kind: 'ConfigMap',
    metadata: {
      name: `${name}-config`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    data,
  };
}

/**
 * Checks if a ConfigMap needs updating.
 */
export function configMapNeedsUpdate(existing: V1ConfigMap, desired: V1ConfigMap): boolean {
  const have = existing.data ?? {};
  const want = desired.data ?? {};
  const keys = new Set([...Object.keys(have), ...Object.keys(want)]);
  return [...keys].some((key) => have[key] !== want[key]);
}

/**
 * The merge patch that makes the cluster ConfigMap's data the desired one: its keys, and the keys
 * the operator no longer writes set to null, which removes them (the Perl scripts and the former
 * init script name of clusters created before v0.170.0, init.sql once bootstrap.initSql is unset)
 */
export function configMapPatch(existing: V1ConfigMap, desired: V1ConfigMap): V1ConfigMap {
  const want = desired.data ?? {};
  const gone = Object.keys(existing.data ?? {}).filter((key) => !(key in want));
  return {
    ...desired,
    data: { ...want, ...Object.fromEntries(gone.map((key) => [key, null])) } as unknown as Record<string, string>,
  };
}

/**
 * Builds the CronJob for periodic Firebird database sweeping (gfix -sweep) of the primary.
 */
export function buildAutoSweepCronJob(cluster: FirebirdCluster, primaryPod?: string): V1CronJob {
  const { name, namespace = 'default' } = cluster.metadata;
  const spec = cluster.spec;
  const autoSweep = spec.autoSweep;
  const schedule = autoSweep?.schedule ?? '0 3 * * *';
  const dbName = autoSweep?.databaseName ?? databaseName(cluster);
  const image = clusterImage(cluster);
  const labels = {
    ...clusterLabels(name),
    'app.kubernetes.io/component': 'sweep',
  };

  const cronJob: V1CronJob = {
    apiVersion: 'batch/v1',
    kind: 'CronJob',
    metadata: {
      name: `${name}-sweep`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      schedule,
      concurrencyPolicy: 'Forbid',
      successfulJobsHistoryLimit: 3,
      failedJobsHistoryLimit: 1,
      jobTemplate: {
        spec: {
          template: {
            metadata: {
              labels,
            },
            spec: jobPodSpec(cluster, {
              restartPolicy: 'OnFailure',
              containers: [
                {
                  name: 'firebird-sweep',
                  image,
                  command: ['/bin/sh', '-c'],
                  // Sweep the primary over the network through its stable headless-Service name
                  // (the <name> Service balances across instances unless read-only routing
                  // labels the primary); the Job needs no access to the instance PVC
                  args: [`gfix -sweep ${instanceHost(cluster, primaryPod ?? `${name}-0`)}:${FIREBIRD_DATA_DIR}/${dbName}`],
                  env: superuserClientEnv(cluster),
                },
              ],
            }),
          },
        },
      },
    },
  };

  return cronJob;
}

/**
 * Checks if an AutoSweep CronJob needs updating.
 */
export function autoSweepCronJobNeedsUpdate(existing: V1CronJob, desired: V1CronJob): boolean {
  const existingSpec = existing.spec;
  const desiredSpec = desired.spec;

  if (!existingSpec || !desiredSpec) return true;
  if (existingSpec.schedule !== desiredSpec.schedule) return true;
  if (Boolean(existingSpec.suspend) !== Boolean(desiredSpec.suspend)) return true;

  const existingContainer = existingSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];
  const desiredContainer = desiredSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];

  if (!existingContainer || !desiredContainer) return true;
  if (existingContainer.image !== desiredContainer.image) return true;
  if (JSON.stringify(existingContainer.args) !== JSON.stringify(desiredContainer.args)) return true;

  return false;
}

/**
 * Builds the NetworkPolicy resource for a FirebirdCluster.
 */
/** A cluster cloning from another one (bootstrap.clone), by its namespace and name */
export interface CloneTarget {
  namespace: string;
  name: string;
}

/** The clusters whose bootstrap.clone reads from `source` */
export function cloneTargets(source: FirebirdCluster, clusters: FirebirdCluster[]): CloneTarget[] {
  const { name, namespace = 'default' } = source.metadata;
  return clusters
    .filter((c) => {
      const clone = c.spec?.bootstrap?.clone;
      const targetNamespace = c.metadata.namespace ?? 'default';
      return clone?.sourceCluster === name && (clone.namespace ?? targetNamespace) === namespace;
    })
    .map((c) => ({ namespace: c.metadata.namespace ?? 'default', name: c.metadata.name }))
    .sort((a, b) => `${a.namespace}/${a.name}`.localeCompare(`${b.namespace}/${b.name}`));
}

export function buildNetworkPolicy(cluster: FirebirdCluster, clones: CloneTarget[] = []): V1NetworkPolicy {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = clusterLabels(name);
  const npConfig = cluster.spec.networkPolicy;

  const ingressRules: V1NetworkPolicyIngressRule[] = npConfig?.ingressFrom?.map((rule) => ({
    _from: [
      ...(rule.podSelector ? [{ podSelector: { matchLabels: rule.podSelector } }] : []),
      ...(rule.namespaceSelector ? [{ namespaceSelector: { matchLabels: rule.namespaceSelector } }] : []),
    ],
    ports: [
      {
        protocol: 'TCP',
        port: 3050,
      },
    ],
  })) ?? [
    {
      ports: [
        {
          protocol: 'TCP',
          port: 3050,
        },
      ],
    },
  ];

  // The cluster's own pods (instances and maintenance Jobs share the cluster label) reach
  // the database over the network, and replicas fetch journal segments from the primary
  const intraClusterRule = {
    _from: [{ podSelector: { matchLabels: { [CLUSTER_LABEL]: name } } }],
    ports: [
      { protocol: 'TCP', port: 3050 },
      // the segment server, or the backup file server without replication (backup Jobs)
      { protocol: 'TCP', port: SEGMENT_PORT },
    ],
  };
  ingressRules.push(intraClusterRule);
  // clusters cloning from this one: their instance pods copy the database with gbak at bootstrap
  if (clones.length > 0) {
    ingressRules.push({
      _from: clones.map((c) => ({
        namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': c.namespace } },
        podSelector: { matchLabels: { [CLUSTER_LABEL]: c.name } },
      })),
      ports: [{ protocol: 'TCP', port: 3050 }],
    });
  }
  // the operator asks the segment servers (replication lag, switchover) and, without replication,
  // the backup file server (restore targets, admission webhook included)
  ingressRules.push({
    _from: [
      {
        namespaceSelector: { matchLabels: { 'kubernetes.io/metadata.name': operatorNamespace() } },
        podSelector: { matchLabels: { 'app.kubernetes.io/name': 'cloudnative-firebird' } },
      },
    ],
    ports: [{ protocol: 'TCP', port: SEGMENT_PORT }],
  });

  const networkPolicy: V1NetworkPolicy = {
    apiVersion: 'networking.k8s.io/v1',
    kind: 'NetworkPolicy',
    metadata: {
      name: `${name}-networkpolicy`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      podSelector: {
        matchLabels: labels,
      },
      policyTypes: ['Ingress'],
      ingress: ingressRules,
    },
  };

  return networkPolicy;
}

/**
 * Checks if a NetworkPolicy needs updating.
 */
/**
 * The client's NetworkPolicy model names the "from" field `_from` and only renames it when it
 * serializes a typed body (create). Merge patches send the object as is, so they need the wire
 * name; without it the "from" restrictions would be dropped and the rules allow every pod.
 */
export function networkPolicyWireFormat(policy: V1NetworkPolicy): object {
  return {
    ...policy,
    spec: {
      ...policy.spec,
      ingress: (policy.spec?.ingress ?? []).map(({ _from, ...rule }) => ({ ...rule, ...(_from ? { from: _from } : {}) })),
    },
  };
}

export function networkPolicyNeedsUpdate(
  existing: V1NetworkPolicy,
  desired: V1NetworkPolicy,
): boolean {
  return JSON.stringify(existing.spec?.ingress ?? []) !== JSON.stringify(desired.spec?.ingress ?? []);
}

/**
 * Builds the CronJob for online database diagnostics (gfix -v -full) of the primary.
 */
export function buildDiagnosticsCronJob(cluster: FirebirdCluster, primaryPod?: string): V1CronJob {
  const { name, namespace = 'default' } = cluster.metadata;
  const spec = cluster.spec;
  const diag = spec.diagnostics;
  const schedule = diag?.schedule ?? '0 4 * * 0';
  const dbName = diag?.databaseName ?? databaseName(cluster);
  const image = clusterImage(cluster);
  const labels = {
    ...clusterLabels(name),
    'app.kubernetes.io/component': 'diagnostics',
  };

  return {
    apiVersion: 'batch/v1',
    kind: 'CronJob',
    metadata: {
      name: `${name}-diagnostics`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    spec: {
      schedule,
      concurrencyPolicy: 'Forbid',
      successfulJobsHistoryLimit: 3,
      failedJobsHistoryLimit: 1,
      jobTemplate: {
        spec: {
          template: {
            metadata: { labels },
            spec: jobPodSpec(cluster, {
              restartPolicy: 'OnFailure',
              containers: [
                {
                  name: 'firebird-diagnostics',
                  image,
                  command: ['/bin/sh', '-c'],
                  // Online validation through the service manager works while clients are
                  // connected (gfix -v needs exclusive access); fail the Job on reported errors
                  args: [
                    `out=$(fbsvcmgr ${instanceHost(cluster, primaryPod ?? `${name}-0`)}:service_mgr action_validate dbname ${FIREBIRD_DATA_DIR}/${dbName} 2>&1); ` +
                      `status=$?; echo "$out"; ` +
                      `[ $status -eq 0 ] && ! echo "$out" | grep -qiE 'error|corrupt'`,
                  ],
                  env: superuserClientEnv(cluster),
                },
              ],
            }),
          },
        },
      },
    },
  };
}

/**
 * Checks if a Diagnostics CronJob needs updating.
 */
export function diagnosticsCronJobNeedsUpdate(existing: V1CronJob, desired: V1CronJob): boolean {
  const existingSpec = existing.spec;
  const desiredSpec = desired.spec;
  if (!existingSpec || !desiredSpec) return true;
  if (existingSpec.schedule !== desiredSpec.schedule) return true;
  if (Boolean(existingSpec.suspend) !== Boolean(desiredSpec.suspend)) return true;
  // image, or the primary after a switchover or failover
  const existingContainer = existingSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];
  const desiredContainer = desiredSpec.jobTemplate?.spec?.template?.spec?.containers?.[0];
  if (!existingContainer || !desiredContainer) return true;
  if (existingContainer.image !== desiredContainer.image) return true;
  if (JSON.stringify(existingContainer.args) !== JSON.stringify(desiredContainer.args)) return true;
  return false;
}

/**
 * Builds the Grafana Dashboard ConfigMap for database metrics visualization.
 */
export function buildGrafanaDashboardConfigMap(cluster: FirebirdCluster): V1ConfigMap {
  const { name, namespace = 'default' } = cluster.metadata;
  const labels = {
    ...clusterLabels(name),
    grafana_dashboard: '1',
  };

  const dashboardJson = JSON.stringify({
    title: `Firebird Cluster - ${name}`,
    uid: `firebird-${name}`,
    tags: ['firebird', 'database', 'cloudnative'],
    timezone: 'browser',
    panels: [
      {
        title: 'Active Attachments',
        type: 'stat',
        targets: [{ expr: `firebird_active_attachments{cluster="${name}"}` }],
      },
      {
        title: 'Page Reads & Writes',
        type: 'timeseries',
        targets: [
          { expr: `rate(firebird_page_reads_total{cluster="${name}"}[5m])`, legendFormat: 'Reads' },
          { expr: `rate(firebird_page_writes_total{cluster="${name}"}[5m])`, legendFormat: 'Writes' },
        ],
      },
      {
        title: 'Transaction Gap (OAT / OIT)',
        type: 'gauge',
        targets: [{ expr: `firebird_oldest_active_transaction{cluster="${name}"}` }],
      },
      // exported by the operator itself (utils/metrics.ts)
      {
        title: 'Ready Instances',
        type: 'stat',
        targets: [
          { expr: `firebird_cluster_ready_instances{namespace="${namespace}",cluster="${name}"}`, legendFormat: 'Ready' },
          { expr: `firebird_cluster_instances{namespace="${namespace}",cluster="${name}"}`, legendFormat: 'Requested' },
        ],
      },
      {
        title: 'Replication Lag (seconds)',
        type: 'timeseries',
        targets: [
          {
            expr: `firebird_replication_lag_seconds{namespace="${namespace}",cluster="${name}"}`,
            legendFormat: '{{pod}}',
          },
        ],
      },
      {
        title: 'Replication Lag (segments)',
        type: 'timeseries',
        targets: [
          {
            expr: `firebird_replication_lag_segments{namespace="${namespace}",cluster="${name}"}`,
            legendFormat: '{{pod}}',
          },
        ],
      },
      // a replica that skipped the primary's segments (JournalBehindReplicas), and its re-seeds
      {
        title: 'Replicas Ahead of the Primary Journal',
        type: 'stat',
        targets: [
          {
            expr: `sum(firebird_replication_ahead_of_primary{namespace="${namespace}",cluster="${name}"}) or vector(0)`,
            legendFormat: 'Ahead',
          },
          {
            expr: `sum(increase(firebird_replication_ahead_reseeds_total{namespace="${namespace}",cluster="${name}"}[1d])) or vector(0)`,
            legendFormat: 'Re-seeded (1d)',
          },
        ],
      },
      // promotions by kind and mode, and the in-place header rounds repeated (ISSUES.md issue 10)
      {
        title: 'Promotions (1d)',
        type: 'timeseries',
        targets: [
          {
            expr: `sum by (kind, mode) (increase(firebird_promotions_total{namespace="${namespace}",cluster="${name}"}[1d]))`,
            legendFormat: '{{kind}} {{mode}}',
          },
          {
            expr: `sum(increase(firebird_promotion_header_retries_total{namespace="${namespace}",cluster="${name}"}[1d]))`,
            legendFormat: 'header retries',
          },
        ],
      },
    ],
  });

  return {
    apiVersion: 'v1',
    kind: 'ConfigMap',
    metadata: {
      name: `${name}-grafana-dashboard`,
      namespace,
      labels,
      ownerReferences: [
        {
          apiVersion: `${API_GROUP}/v1`,
          kind: RESOURCE_KIND,
          name: cluster.metadata.name,
          uid: cluster.metadata.uid ?? '',
          controller: true,
          blockOwnerDeletion: true,
        },
      ],
    },
    data: {
      [`firebird-${name}.json`]: dashboardJson,
    },
  };
}
