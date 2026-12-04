import { V1Lifecycle, V1Pod, V1Probe } from '@kubernetes/client-node';
import { FirebirdCluster, ProbeTimings } from '../types';
import { AGENT_PATH } from './agent';

/**
 * How instance pods start and stop (CloudNativePG startDelay, stopDelay, smartShutdownTimeout and
 * probes). Firebird has no "smart" shutdown that leaves no trace: a database shutdown is recorded
 * in its header and fences the instance (utils/fencing.ts). The smart shutdown here is a preStop
 * hook instead: once the pod is terminating it is out of the Services, so no new clients arrive,
 * and the hook waits for the remote attachments to end before the server gets its signal.
 */

/** Kubernetes' default terminationGracePeriodSeconds */
export const DEFAULT_STOP_DELAY = 30;
/** Period of the startup probe */
export const STARTUP_PROBE_PERIOD = 10;
/** Failures the startup probe allows when only spec.probes.startup sets it */
export const DEFAULT_STARTUP_FAILURES = 30;
/** Seconds between the smart shutdown's attachment counts */
export const SMART_SHUTDOWN_POLL = 2;

const TIMING_FIELDS = ['initialDelaySeconds', 'periodSeconds', 'timeoutSeconds', 'failureThreshold', 'successThreshold'] as const;

/** A probe with the timings of spec.probes over it */
function withTimings(probe: V1Probe, timings?: ProbeTimings): V1Probe {
  const result: V1Probe = { ...probe };
  for (const field of TIMING_FIELDS) if (timings?.[field] !== undefined) result[field] = timings[field];
  return result;
}

/**
 * What fbsvcmgr prints when it reached no server: refused, reset or cut off. Any other answer,
 * an error included (a password the server no longer takes, a database shut down), is the
 * server's own, so it is alive.
 */
export const SERVER_UNREACHED = 'network request|reading data from the connection|writing data to the connection|connection (lost|shutdown|refused)';

/**
 * The firebird container's liveness check (CloudNativePG #11358): a round trip to the server's
 * service manager, which a server whose listener still accepts connections while it is otherwise
 * wedged fails by not answering within the probe's timeout. A fenced instance (its database shut
 * down) is alive: the service manager still answers.
 */
export function serverAnswersCheck(): string {
  return `out=$(fbsvcmgr localhost:service_mgr info_server_version 2>&1) || ! printf '%s' "$out" | grep -qiE '${SERVER_UNREACHED}'`;
}

/**
 * The liveness probe of a segment server's container (segment-server, backup-files): a HEALTH
 * request to it from the pod (fb-agent health), which the isolation check does not count as
 * contact. Two minutes of failures restart the sidecar, not the database server.
 */
export const SEGMENT_SERVER_LIVENESS: V1Probe = {
  exec: { command: [AGENT_PATH, 'health'] },
  initialDelaySeconds: 10,
  periodSeconds: 20,
  timeoutSeconds: 10,
  failureThreshold: 6,
};

/** The firebird container's probes: liveness and readiness always, startup with startDelay or probes.startup */
export function instanceProbes(
  cluster: FirebirdCluster,
  readinessCommand: string[],
): { livenessProbe: V1Probe; readinessProbe: V1Probe; startupProbe?: V1Probe } {
  const { probes, startDelay } = cluster.spec;
  // a minute without an answer (six checks of up to 10 seconds) restarts the server
  const livenessProbe = withTimings(
    { exec: { command: ['/bin/sh', '-c', serverAnswersCheck()] }, initialDelaySeconds: 30, periodSeconds: 10, timeoutSeconds: 10, failureThreshold: 6 },
    probes?.liveness,
  );
  // a short delay: the first checks may fail while the server starts, which only delays
  // readiness, never a restart (the liveness probe starts later)
  const readinessProbe = withTimings(
    { exec: { command: readinessCommand }, initialDelaySeconds: 5, periodSeconds: 5, timeoutSeconds: 5, failureThreshold: 3 },
    probes?.readiness,
  );
  if (startDelay === undefined && !probes?.startup) return { livenessProbe, readinessProbe };
  const failureThreshold = startDelay !== undefined ? Math.max(1, Math.ceil(startDelay / STARTUP_PROBE_PERIOD)) : DEFAULT_STARTUP_FAILURES;
  const startupProbe = withTimings({ tcpSocket: { port: 3050 }, periodSeconds: STARTUP_PROBE_PERIOD, failureThreshold }, probes?.startup);
  return { livenessProbe, readinessProbe, startupProbe };
}

/** The pod's terminationGracePeriodSeconds (spec.stopDelay), or none for Kubernetes' default */
export function terminationGracePeriod(cluster: FirebirdCluster): { terminationGracePeriodSeconds?: number } {
  return cluster.spec.stopDelay !== undefined ? { terminationGracePeriodSeconds: cluster.spec.stopDelay } : {};
}

/**
 * The smart shutdown: counts the remote user attachments (not the operator's sidecars and probes,
 * which attach through localhost) every few seconds until there are none or the timeout passes. A
 * server that does not answer has nothing to wait for. Its lines go to the container's log.
 */
export function smartShutdownScript(databasePath: string, timeoutSeconds: number): string {
  const query =
    "SELECT 'remote=' || COUNT(*) FROM MON$ATTACHMENTS WHERE MON$SYSTEM_FLAG = 0 AND MON$ATTACHMENT_ID <> CURRENT_CONNECTION " +
    "AND MON$REMOTE_ADDRESS IS NOT NULL AND MON$REMOTE_ADDRESS NOT STARTING WITH '127.' AND MON$REMOTE_ADDRESS <> '::1' " +
    "AND MON$REMOTE_ADDRESS NOT STARTING WITH '::ffff:127.';";
  return [
    'wait_clients() {',
    `end=$(( $(date +%s) + ${timeoutSeconds} ))`,
    'while :; do',
    // the query is single-quoted for the shell: its own quotes are written as '\\''
    `  n=$(echo '${query.replace(/'/g, "'\\''")}' | isql -q "localhost:${databasePath}" 2>/dev/null | sed -n 's/.*remote=\\([0-9][0-9]*\\).*/\\1/p')`,
    '  if [ -z "$n" ]; then echo "smart shutdown: the server does not answer, stopping"; return 0; fi',
    '  if [ "$n" = 0 ]; then echo "smart shutdown: no remote attachments, stopping"; return 0; fi',
    `  if [ "$(date +%s)" -ge "$end" ]; then echo "smart shutdown: $n remote attachments after ${timeoutSeconds}s, stopping anyway"; return 0; fi`,
    '  echo "smart shutdown: waiting for $n remote attachments"',
    `  sleep ${SMART_SHUTDOWN_POLL}`,
    'done',
    '}',
    // the hook's output is not kept by Kubernetes, the container's log is (when it can be written)
    'wait_clients >/proc/1/fd/1 2>&1 || wait_clients',
  ].join('\n');
}

/** The firebird container's preStop hook (spec.smartShutdownTimeout), or none */
export function smartShutdownLifecycle(cluster: FirebirdCluster, databasePath: string): V1Lifecycle | undefined {
  const timeout = cluster.spec.smartShutdownTimeout;
  if (!timeout) return undefined;
  return { preStop: { exec: { command: ['/bin/sh', '-c', smartShutdownScript(databasePath, timeout)] } } };
}

/** Seconds past the smart shutdown timeout a stopping primary still holds automatic failover back */
export const SMART_SHUTDOWN_FAILOVER_MARGIN = 10;

/**
 * Whether a pod being deleted may still be in its smart shutdown (spec.smartShutdownTimeout): its
 * server may still serve the clients attached to it, so a primary's failover waits until then
 * (its replicas keep fetching its segments, the sidecars stopping only after the server).
 */
export function smartShutdownInProgress(cluster: FirebirdCluster, pod: V1Pod | undefined, nowMs: number): boolean {
  const timeout = cluster.spec.smartShutdownTimeout;
  const deletion = pod?.metadata?.deletionTimestamp;
  if (!timeout || !deletion) return false;
  const grace = pod.metadata?.deletionGracePeriodSeconds ?? pod.spec?.terminationGracePeriodSeconds ?? DEFAULT_STOP_DELAY;
  // the deletion timestamp is when the grace period ends
  const started = new Date(deletion).getTime() - grace * 1000;
  return nowMs < started + (timeout + SMART_SHUTDOWN_FAILOVER_MARGIN) * 1000;
}

/** Errors of stopDelay, smartShutdownTimeout, switchoverDelay, startDelay and probes */
export function lifecycleErrors(spec: FirebirdCluster['spec']): string[] {
  const errors: string[] = [];
  const positive = (field: string, value: unknown, min = 1) => {
    if (value === undefined) return true;
    if (typeof value !== 'number' || !Number.isInteger(value) || value < min) {
      errors.push(`${field} must be an integer of at least ${min}`);
      return false;
    }
    return true;
  };
  positive('stopDelay', spec.stopDelay);
  // 0 is no wait, as unset (CloudNativePG's default since 1.31)
  if (positive('smartShutdownTimeout', spec.smartShutdownTimeout, 0) && spec.smartShutdownTimeout) {
    const stop = spec.stopDelay ?? DEFAULT_STOP_DELAY;
    if (spec.smartShutdownTimeout >= stop) errors.push(`smartShutdownTimeout (${spec.smartShutdownTimeout}) must be below stopDelay (${stop}): the server needs time to stop after it`);
  }
  positive('switchoverDelay', spec.switchoverDelay, 0);
  positive('startDelay', spec.startDelay);
  for (const kind of ['liveness', 'readiness', 'startup'] as const) {
    const timings = spec.probes?.[kind];
    if (!timings) continue;
    positive(`probes.${kind}.initialDelaySeconds`, timings.initialDelaySeconds, 0);
    for (const field of ['periodSeconds', 'timeoutSeconds', 'failureThreshold', 'successThreshold'] as const) positive(`probes.${kind}.${field}`, timings[field]);
    if (kind !== 'readiness' && timings.successThreshold !== undefined && timings.successThreshold !== 1) {
      errors.push(`probes.${kind}.successThreshold must be 1 (Kubernetes)`);
    }
  }
  return errors;
}
