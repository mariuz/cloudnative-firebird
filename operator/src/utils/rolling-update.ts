import { V1Pod, V1StatefulSet } from '@kubernetes/client-node';
import { FirebirdCluster, SwitchoverStatus } from '../types';
import { replicationEnabled } from './replication';
import { isPodReady } from './routing';

/**
 * Rolling updates with the primary last (CloudNativePG `primaryUpdateStrategy` /
 * `primaryUpdateMethod`).
 *
 * The StatefulSet uses the OnDelete update strategy, so a template change (image, resources,
 * configuration) restarts no pod by itself: the operator rolls the pods, which lets it resize
 * them in place when only container resources changed (utils/in-place.ts). It restarts the
 * outdated replicas one at a time, each only once every instance is ready again, and the primary
 * last:
 *
 * - `primaryUpdateMethod: restart` (default): the primary pod is restarted in place.
 * - `primaryUpdateMethod: switchover`: an updated replica is promoted through the targetPrimary
 *   annotation; the demoted primary restarts on the new revision. Falls back to a restart when no
 *   updated replica is ready or the last switchover to it failed.
 * - `primaryUpdateStrategy: supervised`: the primary is left alone until the user switches over
 *   (targetPrimary annotation) or deletes its pod.
 *
 * Fenced instances are not restarted; they are updated once unfenced.
 *
 * Without replication the instances are independent: they are restarted one at a time, highest
 * ordinal first (as the StatefulSet controller's RollingUpdate did), with no switchover and no
 * supervision.
 *
 * The synchronous standby (replication.mode sync) is the last replica restarted. It is restarted
 * only once it is no longer being attached or detached, and not while it is to be handed over to
 * another replica or detached first (utils/synchronous.ts, handoverForUpdate).
 */

/**
 * How long automatic failover leaves a primary alone after the rolling update restarted it
 * (at least failover.delaySeconds): a planned restart must not turn into a lossy failover.
 */
export const PRIMARY_RESTART_GRACE_SECONDS = 300;

/** Pods created within this many seconds of the primary's were recreated together with it */
export const RECREATED_TOGETHER_SECONDS = 60;

/**
 * Whether every instance pod was recreated together with the primary, less than `graceMs` ago:
 * all of them were deleted at once (kubectl delete pod -l, a namespace-wide restart). The primary
 * then starts again instead of being failed over to whichever replica is ready first, which would
 * re-seed it and lose what it had not shipped (CloudNativePG #11940). A primary recreated alone
 * (its node lost) or restarted in place (its container) is not covered: those are failed over.
 */
export function recreatedTogether(pods: V1Pod[], primary: V1Pod | undefined, graceMs: number, now = Date.now()): boolean {
  if (!primary || primary.metadata?.deletionTimestamp) return false;
  const created = (p: V1Pod) => (p.metadata?.creationTimestamp ? new Date(p.metadata.creationTimestamp).getTime() : NaN);
  const primaryCreated = created(primary);
  if (Number.isNaN(primaryCreated) || now - primaryCreated >= graceMs) return false;
  const live = pods.filter((p) => !p.metadata?.deletionTimestamp);
  return live.length > 1 && live.every((p) => Math.abs(created(p) - primaryCreated) <= RECREATED_TOGETHER_SECONDS * 1000);
}

/** Pod label set by the StatefulSet controller with the revision the pod was created from */
export const REVISION_LABEL = 'controller-revision-hash';

export interface RollingUpdatePlan {
  /** StatefulSet revision the pods are updated to */
  revision: string;
  /** Instance pods not created from that revision */
  outdated: string[];
  /** Pod to delete now (the StatefulSet recreates it from the new revision) */
  restart?: string;
  /** Replica to promote through the targetPrimary annotation */
  switchoverTo?: string;
  message: string;
}

const ordinal = (pod: string) => Number(pod.slice(pod.lastIndexOf('-') + 1));

/**
 * Decides the next step of a rolling update. Returns undefined for a hibernated cluster, or when
 * the StatefulSet controller has not observed the latest template yet.
 */
export function planRollingUpdate(options: {
  cluster: FirebirdCluster;
  statefulSet: V1StatefulSet;
  pods: V1Pod[];
  primaryPod: string;
  fenced: string[];
  /** A switchover, failover or re-seed is in progress: restart nothing */
  busy?: string;
  lastSwitchover?: SwitchoverStatus;
  /** The synchronous standbys of the primary; hold: not to be restarted now */
  syncStandbys?: Array<{ pod: string; hold: boolean }>;
}): RollingUpdatePlan | undefined {
  const { cluster, statefulSet, pods, primaryPod, fenced, busy, lastSwitchover } = options;
  const syncStandbys = options.syncStandbys ?? [];
  if (cluster.spec.hibernated) return undefined;
  const revision = statefulSet.status?.updateRevision;
  const generation = statefulSet.metadata?.generation ?? 0;
  if (!revision || (statefulSet.status?.observedGeneration ?? 0) < generation) return undefined;

  const name = (p: V1Pod) => p.metadata?.name ?? '';
  const outdated = pods
    .filter((p) => p.metadata?.labels?.[REVISION_LABEL] !== revision)
    .map(name)
    .sort((a, b) => ordinal(a) - ordinal(b));
  const plan: RollingUpdatePlan = { revision, outdated, message: '' };
  if (outdated.length === 0) {
    plan.message = `all instances run revision ${revision}`;
    return plan;
  }
  if (busy) {
    plan.message = `waiting: ${busy}`;
    return plan;
  }
  // an outdated pod no node took (e.g. a required anti-affinity no node can meet) never ran: it is
  // recreated from the new revision at once, instead of being waited for
  const unscheduled = pods.find(
    (p) => outdated.includes(name(p)) && !p.metadata?.deletionTimestamp && p.status?.phase === 'Pending' && !p.spec?.nodeName,
  );
  if (unscheduled) {
    plan.restart = name(unscheduled);
    plan.message = `recreating ${name(unscheduled)} on revision ${revision}: it was never scheduled`;
    return plan;
  }
  // a pod of the new revision no node took does not hold the others back: it may be waiting for
  // them (a required anti-affinity applies to the pods already running, which keep the old rule)
  const neverScheduled = (p: V1Pod) => p.status?.phase === 'Pending' && !p.spec?.nodeName && !outdated.includes(name(p));
  const notReady = pods.filter(
    (p) => !fenced.includes(name(p)) && !neverScheduled(p) && (p.metadata?.deletionTimestamp || !isPodReady(p)),
  );
  if (notReady.length > 0 || pods.length < cluster.spec.instances) {
    plan.message = `waiting for all instances to be ready before restarting the next one (${outdated.join(', ')} outdated)`;
    return plan;
  }

  // Replication just enabled: the primary still runs without it and has no seed for the replicas
  // (they could never become ready), so it goes first: its init container enables publication
  // and writes the offline bootstrap seed from which the replicas are then seeded.
  const replication = replicationEnabled(cluster);
  const primary = pods.find((p) => name(p) === primaryPod);
  if (
    replication &&
    primary &&
    outdated.includes(primaryPod) &&
    !fenced.includes(primaryPod) &&
    (primary.spec?.containers ?? []).length > 0 &&
    !primary.spec!.containers.some((c) => c.name === 'segment-server')
  ) {
    plan.restart = primaryPod;
    plan.message = `replication enabled: restarting the primary ${primaryPod} first to publish and seed the replicas`;
    return plan;
  }

  // replicas first, highest ordinal first like the StatefulSet controller; the synchronous
  // standby last
  const replicas = [...outdated].reverse().filter((pod) => pod !== primaryPod && !fenced.includes(pod));
  const sync = (pod: string) => syncStandbys.find((s) => s.pod === pod);
  // synchronous standbys from the highest ordinal down (rollingUpdateTarget), each once handed over
  const replica = replicas.find((pod) => !sync(pod)) ?? replicas[0];
  if (replica && sync(replica)?.hold) {
    plan.message = `waiting for the synchronous standby ${replica} to be handed over or detached before restarting it`;
    return plan;
  }
  if (replica) {
    plan.restart = replica;
    plan.message = `restarting ${replication ? 'replica ' : ''}${replica} on revision ${revision}`;
    return plan;
  }
  if (!outdated.includes(primaryPod)) {
    plan.message = `fenced instances are updated once unfenced (${outdated.join(', ')} outdated)`;
    return plan;
  }
  if (fenced.includes(primaryPod)) {
    plan.message = `the primary ${primaryPod} is fenced: it is updated once unfenced`;
    return plan;
  }
  if (!replication) {
    plan.restart = primaryPod;
    plan.message = `restarting ${primaryPod} on revision ${revision}`;
    return plan;
  }
  if (cluster.spec.primaryUpdateStrategy === 'supervised') {
    plan.message =
      `replicas updated; waiting for a switchover (targetPrimary annotation) or a restart of the primary ` +
      `${primaryPod} (primaryUpdateStrategy: supervised)`;
    return plan;
  }
  if (cluster.spec.primaryUpdateMethod === 'switchover') {
    const target = pods
      .map(name)
      .filter((pod) => pod !== primaryPod && !fenced.includes(pod) && !outdated.includes(pod))
      .sort((a, b) => ordinal(a) - ordinal(b))
      .find(
        (pod) =>
          !(lastSwitchover?.phase === 'Failed' && lastSwitchover.target === pod && lastSwitchover.from === primaryPod),
      );
    if (target) {
      plan.switchoverTo = target;
      plan.message = `switching over from ${primaryPod} to ${target} to update the primary`;
      return plan;
    }
  }
  plan.restart = primaryPod;
  plan.message = `restarting the primary ${primaryPod} on revision ${revision}`;
  return plan;
}

/**
 * An instance pod no node took, found unschedulable before another instance pod was (re)created:
 * the new pod may lift what kept it off the nodes (a required anti-affinity of the pod it replaced),
 * but the scheduler may not look at it again for minutes. Recreating it has it scheduled at once;
 * the new pod's own finding is later than every other pod, so this happens once per change.
 */
export function staleUnschedulablePod(pods: V1Pod[]): string | undefined {
  const time = (t: Date | string | undefined) => (t ? new Date(t).getTime() : NaN);
  for (const pod of pods) {
    if (pod.metadata?.deletionTimestamp || pod.status?.phase !== 'Pending' || pod.spec?.nodeName) continue;
    const scheduled = (pod.status?.conditions ?? []).find((c) => c.type === 'PodScheduled');
    if (scheduled?.status !== 'False' || scheduled.reason !== 'Unschedulable') continue;
    const foundAt = time(scheduled.lastTransitionTime);
    const later = pods.some(
      (other) => other !== pod && !other.metadata?.deletionTimestamp && time(other.metadata?.creationTimestamp) > foundAt,
    );
    if (later) return pod.metadata?.name;
  }
  return undefined;
}

/**
 * The synchronous standby a rolling update restarts next: once only synchronous standbys
 * (syncStandbys) are outdated, the highest ordinal of them; without synchronous standbys, the only
 * outdated replica left (fenced instances aside). Undefined for a hibernated cluster, or when
 * other replicas are restarted first.
 */
export function rollingUpdateTarget(
  cluster: FirebirdCluster,
  statefulSet: V1StatefulSet | undefined,
  pods: V1Pod[],
  primaryPod: string,
  fenced: string[],
  syncStandbys: string[] = [],
): string | undefined {
  if (!statefulSet || cluster.spec.hibernated) return undefined;
  const revision = statefulSet.status?.updateRevision;
  if (!revision || (statefulSet.status?.observedGeneration ?? 0) < (statefulSet.metadata?.generation ?? 0)) return undefined;
  const outdated = pods
    .filter((p) => p.metadata?.labels?.[REVISION_LABEL] !== revision)
    .map((p) => p.metadata?.name ?? '')
    .filter((pod) => pod !== primaryPod && !fenced.includes(pod));
  if (syncStandbys.length === 0) return outdated.length === 1 ? outdated[0] : undefined;
  if (outdated.length === 0 || outdated.some((pod) => !syncStandbys.includes(pod))) {
    // other replicas first; a lone outdated replica is the target all the same
    return outdated.length === 1 ? outdated[0] : undefined;
  }
  return [...outdated].sort((a, b) => ordinal(b) - ordinal(a))[0];
}
