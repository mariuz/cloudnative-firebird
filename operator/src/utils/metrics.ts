/**
 * Prometheus metrics of the operator, served on /metrics of the health port (8080) in the text
 * exposition format. The gauges describe each cluster as of its last reconcile; replication lag is
 * the operator's own measurement from the segment servers (utils/replication-lag.ts), so it needs
 * no exporter sidecar.
 */
import { FirebirdBackup, FirebirdCluster, FirebirdClusterStatus } from '../types';

type Labels = Record<string, string>;

interface MetricFamily {
  help: string;
  type: 'gauge' | 'counter';
  /** series keyed by their rendered labels */
  series: Map<string, { labels: Labels; value: number }>;
}

const escape = (v: string) => v.replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
const render = (labels: Labels) =>
  Object.keys(labels).length
    ? `{${Object.entries(labels)
        .map(([k, v]) => `${k}="${escape(v)}"`)
        .join(',')}}`
    : '';

export class MetricsRegistry {
  private readonly families = new Map<string, MetricFamily>();

  private family(name: string, type: MetricFamily['type'], help: string): MetricFamily {
    let f = this.families.get(name);
    if (!f) {
      f = { help, type, series: new Map() };
      this.families.set(name, f);
    }
    return f;
  }

  set(name: string, help: string, labels: Labels, value: number): void {
    this.family(name, 'gauge', help).series.set(render(labels), { labels, value });
  }

  /** A gauge that only grows: keeps the larger of its value and `value` */
  max(name: string, help: string, labels: Labels, value: number): void {
    const f = this.family(name, 'gauge', help);
    const key = render(labels);
    const current = f.series.get(key)?.value;
    if (current === undefined || value > current) f.series.set(key, { labels, value });
  }

  inc(name: string, help: string, labels: Labels, by = 1): void {
    const f = this.family(name, 'counter', help);
    const key = render(labels);
    f.series.set(key, { labels, value: (f.series.get(key)?.value ?? 0) + by });
  }

  /** Removes every series whose labels include all of `match` (e.g. a deleted cluster) */
  remove(match: Labels): void {
    for (const f of this.families.values()) {
      for (const [key, s] of f.series) {
        if (Object.entries(match).every(([k, v]) => s.labels[k] === v)) f.series.delete(key);
      }
    }
  }

  /** Removes the series of the given families whose labels include all of `match` */
  removeFamilies(names: string[], match: Labels): void {
    for (const name of names) {
      const f = this.families.get(name);
      if (!f) continue;
      for (const [key, s] of f.series) {
        if (Object.entries(match).every(([k, v]) => s.labels[k] === v)) f.series.delete(key);
      }
    }
  }

  /** Prometheus text exposition format */
  render(): string {
    const out: string[] = [];
    for (const [name, f] of [...this.families].sort(([a], [b]) => a.localeCompare(b))) {
      if (f.series.size === 0) continue;
      out.push(`# HELP ${name} ${f.help}`, `# TYPE ${name} ${f.type}`);
      for (const [key, s] of f.series) out.push(`${name}${key} ${Number.isFinite(s.value) ? s.value : 'NaN'}`);
    }
    return out.join('\n') + '\n';
  }
}

/** The operator's registry */
export const metrics = new MetricsRegistry();

/** Records a cluster's state after a reconcile; replica series not reported any more disappear */
export function recordClusterMetrics(cluster: FirebirdCluster, status: Partial<FirebirdClusterStatus>): void {
  const base = { namespace: cluster.metadata.namespace ?? 'default', cluster: cluster.metadata.name };
  // lag series of replicas that are gone (scaled away, promoted, unmeasured) must not linger
  metrics.removeFamilies(
    [
      'firebird_replication_lag_seconds',
      'firebird_replication_lag_segments',
      'firebird_replication_pending_segments',
      'firebird_replication_applied_sequence',
      'firebird_replication_ahead_of_primary',
      'firebird_replication_diverged',
      'firebird_replication_last_archived_sequence',
      'firebird_cluster_phase',
    ],
    base,
  );
  // one series, the current phase (alerts leave hibernated and paused clusters alone)
  if (status.phase) metrics.set('firebird_cluster_phase', 'The cluster phase (1 for the current one)', { ...base, phase: status.phase }, 1);
  metrics.set('firebird_cluster_instances', 'Instances requested by spec.instances', base, cluster.spec.instances);
  metrics.set('firebird_cluster_ready_instances', 'Instances whose pod is ready', base, status.readyInstances ?? 0);
  metrics.set('firebird_cluster_fenced_instances', 'Instances fenced by the fencedInstances annotation', base, status.fencedInstances?.length ?? 0);
  metrics.set('firebird_cluster_ready', '1 when the cluster phase is Running', base, status.phase === 'Running' ? 1 : 0);
  metrics.set('firebird_cluster_segment_tls', '1 when segment shipping is encrypted (spec.segmentTLS.enabled)', base, cluster.spec.segmentTLS?.enabled === true ? 1 : 0);
  const repl = status.replicationStatus;
  if (repl?.lastArchivedSequence !== undefined) {
    metrics.set('firebird_replication_last_archived_sequence', 'Last journal segment archived on the primary', base, repl.lastArchivedSequence);
  }
  for (const r of repl?.replicas ?? []) {
    // the declarative databases' lag: the same gauges with a database label (the cluster
    // database's series have none)
    for (const d of r.databases ?? []) {
      if (d.lagSeconds === undefined) continue;
      const labels = { ...base, pod: r.name, database: d.database };
      metrics.set('firebird_replication_lag_seconds', 'Age of the oldest archived journal segment the replica has not applied', labels, d.lagSeconds);
      metrics.set('firebird_replication_lag_segments', 'Archived journal segments the replica has not applied', labels, d.lagSegments ?? 0);
      metrics.set('firebird_replication_pending_segments', 'Segments received by the replica but not applied yet', labels, d.pendingSegments ?? 0);
      metrics.set('firebird_replication_applied_sequence', 'Journal segment applied by the replica', labels, d.appliedSequence ?? 0);
    }
    if (r.lagSeconds === undefined) continue;
    const labels = { ...base, pod: r.name };
    metrics.set('firebird_replication_lag_seconds', 'Age of the oldest archived journal segment the replica has not applied', labels, r.lagSeconds);
    metrics.set('firebird_replication_lag_segments', 'Archived journal segments the replica has not applied', labels, r.lagSegments ?? 0);
    metrics.set('firebird_replication_pending_segments', 'Segments received by the replica but not applied yet', labels, r.pendingSegments ?? 0);
    metrics.set('firebird_replication_applied_sequence', 'Journal segment applied by the replica', labels, r.appliedSequence ?? 0);
    metrics.set(
      'firebird_replication_ahead_of_primary',
      '1 when the replica applied a later segment than the primary last archived (it no longer follows the primary)',
      labels,
      r.aheadOfPrimary ? 1 : 0,
    );
    metrics.set(
      'firebird_replication_diverged',
      "1 when the replica holds segments of another timeline than the primary's (a lost primary's): it is re-seeded",
      labels,
      r.diverged || r.databases?.some((d) => d.diverged) ? 1 : 0,
    );
  }
}

/** Counts a re-seed the operator started for a replica ahead of the primary's journal */
export function recordAheadReseed(cluster: FirebirdCluster, pod: string): void {
  metrics.inc(
    'firebird_replication_ahead_reseeds_total',
    'Re-seeds the operator started for replicas ahead of the primary journal (JournalBehindReplicas)',
    { namespace: cluster.metadata.namespace ?? 'default', cluster: cluster.metadata.name, pod },
  );
}

/** Counts a re-seed the operator started for a replica whose segments diverged from the primary's timeline */
export function recordDivergedReseed(cluster: FirebirdCluster, pod: string): void {
  metrics.inc(
    'firebird_replication_diverged_reseeds_total',
    "Re-seeds the operator started for replicas whose segments diverged from the primary's timeline (ReplicaDiverged)",
    { namespace: cluster.metadata.namespace ?? 'default', cluster: cluster.metadata.name, pod },
  );
}

/** Counts a reconcile of the cluster by result (success or error) */
export function recordReconcile(cluster: FirebirdCluster, result: 'success' | 'error'): void {
  metrics.inc(
    'firebird_operator_reconciles_total',
    'Cluster reconciles by result',
    { namespace: cluster.metadata.namespace ?? 'default', cluster: cluster.metadata.name, result },
  );
}

/**
 * Counts a promotion of a switchover or failover: in place, or offline (a restart of the target,
 * when the in-place promotion was not requested or failed), and the extra header rounds an
 * in-place promotion took (the server went online without the sequence written, ISSUES.md issue 10)
 */
export function recordPromotion(cluster: FirebirdCluster, kind: 'switchover' | 'failover', mode: 'in_place' | 'offline', rounds = 1): void {
  const base = { namespace: cluster.metadata.namespace ?? 'default', cluster: cluster.metadata.name };
  metrics.inc('firebird_promotions_total', 'Promotions of a new primary by kind (switchover, failover) and mode (in_place, offline)', { ...base, kind, mode });
  if (rounds > 1) {
    metrics.inc(
      'firebird_promotion_header_retries_total',
      'Header rounds an in-place promotion repeated because the server went online without the replication sequence written',
      base,
      rounds - 1,
    );
  }
}

/** A restore drill's outcome (FirebirdScheduledBackup spec.restoreDrill) */
export function recordRestoreDrill(namespace: string, scheduledBackup: string, cluster: string, ok: boolean, at: number): void {
  const labels = { namespace, scheduled_backup: scheduledBackup, cluster };
  metrics.set('firebird_restore_drill_last_outcome', 'Outcome of the schedule\'s last restore drill: 1 when its backup restored and validated, 0 when not', labels, ok ? 1 : 0);
  if (ok) metrics.max('firebird_restore_drill_last_success_timestamp_seconds', 'When the schedule\'s last successful restore drill ended (Unix seconds)', labels, Math.floor(at / 1000));
}

/**
 * Records a finished backup of a cluster: the time of its last successful backup (its completion
 * time) and of its last failed one (when it started, or was created if it never started). Taken
 * from the backup's status, so the reconciles of the backups after an operator restart give the
 * same values (no counter to reset); alerts compare the two (config/monitoring/prometheusrule.yaml).
 */
export function recordBackupOutcome(backup: FirebirdBackup, status: FirebirdBackup['status'] = backup.status): void {
  const phase = status?.phase;
  if (phase !== 'Completed' && phase !== 'Failed') return;
  const at = Date.parse(
    (phase === 'Completed' ? status?.completionTime : undefined) ??
      status?.startTime ??
      String(backup.metadata.creationTimestamp ?? ''),
  );
  if (!Number.isFinite(at)) return;
  const labels = { namespace: backup.metadata.namespace ?? 'default', cluster: backup.spec.clusterName };
  if (phase === 'Completed') {
    metrics.max('firebird_backup_last_success_timestamp_seconds', 'Completion time of the cluster\'s last successful backup (Unix seconds)', labels, Math.floor(at / 1000));
  } else {
    metrics.max('firebird_backup_last_failure_timestamp_seconds', 'Start time of the cluster\'s last failed backup (Unix seconds)', labels, Math.floor(at / 1000));
  }
}
