# TODO

Open work, roughly in priority order. Firebird-level problems found while building the operator
are described, with reproduction steps, in [ISSUES.md](ISSUES.md).

## Roadmap

Planned 2026-11-19, after the Rust agent (docs/rust-agent-roadmap.md) was done, most valuable first:

- [x] **Declarative databases on replicated clusters**: `FirebirdDatabase` works on clusters
  without replication only, so a replicated cluster has its one database. Firebird's
  `replication.conf` takes one section per database; each needs its own journal, archive, seed,
  segment serving and promotion. The largest item, and the main functional gap.
  Design and phases: [docs/multi-database-replication.md](docs/multi-database-replication.md).
  Phase 1a (the agent serves and pulls several databases, `DB <file>`): v0.177.0.
  Phase 1b (the replication init of each database, `init-databases.sh`): v0.178.0.
  Phase 2a (the operator creates and replicates them, behind the `replicated-databases:
  experimental` annotation): v0.179.0.
  Phase 2b (removal from every instance, the lag per database): v0.180.0.
  Phase 3 (switchover, failover and fencing over every database): v0.181.0.
  Phase 4a (physical backups of a FirebirdDatabase, on a replica too): v0.182.0.
  Phase 4b (the journal archive upload and point-in-time recovery per database): v0.183.0.
  Volume snapshots and replica clusters refused while declarative databases are replicated, and
  the archive and its point-in-time recovery tested end to end: v0.184.0. The annotation is gone
  (FirebirdDatabase accepted on every replicated cluster that is not a replica cluster): v0.185.0.
- [x] **Alerting rules** (v0.174.0): `config/monitoring/firebird.rules.yaml` (operator, cluster,
  replication and backup alerts), a `PrometheusRule` in `config/deploy` and the chart
  (`prometheusRule.enabled`), tested with `promtool test rules` in the CI; the operator exports
  the cluster's phase and the times of its last successful and failed backups for them.
- [x] **Upgrade CI from older releases** (v0.175.0): the "Operator upgrade" job also starts from
  v0.169.0, with and without the agent opt-in, and checks the agent, no Perl, no proxy and a clean
  cluster ConfigMap after the upgrade. Its first run found that a merge patch never removed keys
  from the ConfigMap, and that the ConfigMap was written on every reconcile: both fixed.
- [x] **The metrics exporter over the agent's own connection** (v0.186.0): it started an `isql` per
  query on every scrape. `monitoring.customQueriesClient: agent` runs the queries over the agent's
  own Firebird client, one attachment per scrape, with typed values; opt-in, `isql` stays the
  default. Next: make it the default once it has run for a while (compare `hack/agent/metrics.sh`'s
  times per scrape).
- [x] **Object stores other than S3**: backups, the journal archive and replica clusters speak
  S3 (and S3-compatible endpoints: MinIO, GCS interoperability). Native Azure Blob and GCS, as
  CloudNativePG's Barman Cloud has. Design and phases (the cloud APIs directly from the agent,
  `fb-agent objects` on Apache Arrow's `object_store`; `azureBlob` and `gcs` beside every `s3`
  field; the `aws` CLI until the agent becomes S3's default):
  [docs/object-stores.md](docs/object-stores.md). Phase 1a (`fb-agent objects`, tested against
  S3, Azurite and fake-gcs-server): v0.187.0. Phase 1b (the S3 opt-in, `s3.client: agent`, at
  every call site): v0.188.0. Phase 2 (backups, restores, bootstrap and retention on Azure Blob
  and GCS): v0.189.0. Phase 3 (the journal archive and point-in-time recovery on Azure Blob and
  GCS): v0.190.0. Phase 4 (replica clusters following an Azure Blob or GCS archive): v0.191.0.
  Phase 5 (the agent by default for S3, `client: aws` deprecated): v0.192.0; the aws CLI
  (`client: aws`, `clientImage`) removed: v0.193.0. GCS uploads (no emulator takes them) are
  tested in the kind CI against a real bucket, with the `GCS_CI_KEY` secret and the
  `GCS_CI_BUCKET` variable.
- [ ] **A CloudNativePG sweep**: the last stopped at `9ec88ff` (2026-12-03, 1.31.0-rc1).
- [ ] **Firebird 6 readiness**: when Firebird 6 is released, run the "Firebird formats" workflow
  against it and move the default image once it is stable (below).

## Replication

- [ ] **File the publication deadlock upstream** ([ISSUES.md](ISSUES.md) issue 1): the report,
  with the diagnosis from symbolized thread stacks, is ready in
  [docs/upstream](docs/upstream/01-replication-manager-header-deadlock.md); file it and track the
  fix version. Replication stays experimental until then. Still unfixed in `master` at `4fed06f`
  (2026-10-18; swept 2026-10-23), so the report applies as written. The weekly "Firebird issues"
  workflow (`hack/repro/run-all.sh`) re-runs the reproduction against Firebird 4, 5 and the 6
  snapshot: a run where it stops reproducing on a new build is the signal to look for the fix.
- [ ] **File the commit/TIP window upstream** ([ISSUES.md](ISSUES.md) issue 2, confirmed): the
  report is ready in [docs/upstream](docs/upstream/02-commit-journaled-before-tip.md). Still in
  `master` at `4fed06f` (swept 2026-10-23); the weekly "Firebird issues" workflow re-runs
  `tip-window.sh` and `replica-seed-race.sh` too.
- [x] **Failover safety**: since v0.86.0 the primary can hold and renew the Lease itself
  (`failover.primaryLease`, CloudNativePG 1.30's promotion mutex): it fences itself when the
  Lease names another instance or cannot be renewed, and the operator promotes only once the
  Lease expired; since v0.87.0 new clusters get it by default (`PRIMARY_LEASE_DEFAULT`), clusters
  from before are pinned to the operator-moved Lease, and since v0.88.0 `PRIMARY_LEASE_MIGRATE`
  moves the pinned ones over one at a time. The isolation check fences a primary
  cut off from both the API server and every replica (v0.52.0), and since v0.74.0 also one that
  neither the operator nor any replica has reached for `contactTimeoutSeconds`, before a cut-off
  primary is failed over (v0.63.0), since v0.78.0 also when cluster DNS fails with the partition
  (the peers known from the last answer and the addresses the operator publishes, v0.80.0).
- [ ] **File the refused-attachment header write upstream** ([ISSUES.md](ISSUES.md) issue 10,
  the root cause found 2026-11-09): an attachment refused for a full shutdown writes the header
  page it read (`PAG_attachment_id` before the shutdown check in `internalAttachDatabase`), which
  overwrote the replication sequence written offline. Reproduced on 4.0, 5.0 and the 6.0 snapshot
  (`hack/repro/refused-attachment.sh`). The report is ready in
  [docs/upstream](docs/upstream/03-refused-attachment-writes-header.md). The operator's handling
  since v0.147.0 (the file's lock held during the write) prevents it, and since v0.153.0 the
  segment server explains it with this cause.
- [ ] **Synchronous replication follow-ups** (one standby since v0.53.0, several since v0.61.0):
  a commit-time "any N of M" quorum is not possible (Firebird's `Manager::flush` sends each change
  to every `sync_replica` and fails the commit when one fails); since v0.202.0
  `synchronous.replaceUnavailable` replaces a standby down for `standbyUnavailableSeconds` by
  another replica in one pause, keeping N synchronous standbys out of the M. Attaching and detaching
  without the short write pause is not possible with Firebird 5 or 6: `sync_replica` is read
  only when the database is opened, after every attachment closed, and nothing reloads it
  (verified v0.85.0, [ISSUES.md](ISSUES.md) issue 9); the Job now reports the pause's length.
  A restart of the only replica in `required` mode blocks writes by definition; since v0.73.0
  `detachForUpdates` lets rolling updates detach it first (asynchronous commits meanwhile), while
  other restarts (crash, drain) still block writes until it is back.
  Standbys are chosen outside the primary's failure domain since v0.198.0 (`nodeFailureDomainKeys`,
  `podFailureDomainKeys`), and moved out of the primary's zone in `synchronous.rebalance` windows
  since v0.200.0 (attach first, then detach: writes pause twice).
- [ ] **Firebird internal formats**: seeding writes the replica control file
  (`ControlFile::DataV1` in `src/remote/server/ReplServer.cpp`) and switchover writes the
  `HDR_repl_seq` header clump (`src/jrd/ods.h`). Verified for Firebird 4.0.7 (ODS 13.0), 5.0.4
  (ODS 13.1) and the 6.0 snapshot (ODS 14.0, new header page layout, handled). Since v0.81.0
  `hack/firebird-formats/verify.sh` checks both against an image's own engine and replica
  server, weekly for the 6 snapshot ("Firebird formats" workflow). Last run by hand on
  2026-11-09: passed for 4.0.7.3271 (ODS 13.0), 5.0.4.1812 (ODS 13.1) and the 6 snapshot
  T6.0.0.2455 (ODS 14.0), built from `master` at `67dbeb4`, the current head. There
  `ControlFile::DataV1` is still the only control file version (`CTL_VERSION1`) and
  `HDR_repl_seq` is still clump 11. Run it (`workflow_dispatch`)
  for the Firebird 6 release and every later major version (an unknown ODS is refused, not
  guessed), or replace them with supported mechanisms if Firebird adds any.

- [x] **Measure the segment server, and serve long requests concurrently** (v0.154.0, Phase 0 of
  the [Rust agent proposal](docs/rust-agent-roadmap.md)): reproduced (a seed longer than
  `contactTimeoutSeconds` fenced the primary) and fixed: GET, SEED, TXNS and PLAN are answered by
  child processes. The measurements are in the proposal.

## Backups and restore

- [x] **Scheduled restore drills of logical backups** (v0.199.0): `restoreDrill.schedule` on a
  logical `FirebirdScheduledBackup` restores the series' newest backup in a Job of its own (embedded
  `gbak -c`, then `gfix -v -full`), and records the outcome in `status.restoreDrill`, as an event
  and as metrics.

- [x] **Restore drills of physical backups** (v0.207.0): the newest nbackup of a physical schedule
  with the files it builds on (found by their GUIDs, whichever schedule or `FirebirdBackup` took
  them), restored with `nbackup -R` and validated in a Job like the logical drills.
- [ ] **Restore drills of point-in-time recovery and volume snapshots**: replay the archived
  journal on the restored chain in the drill's Job, up to its newest segment; and restore the newest
  snapshot of a `volumeSnapshot` schedule into a temporary PVC, validate its databases and delete
  the PVC. For either, optionally compare the row counts of chosen tables.

## Users

Nothing open.

## Other roadmap items

From the sweep of CloudNativePG's main branch after 1.30.1 (2026-10-26,
[docs/cloudnative-pg-review.md](docs/cloudnative-pg-review.md)), most important first. The sweeps
of 2026-10-28 (to `036d116`) and 2026-11-01 (to `4383dbf`) added nothing open; the one of
2026-11-07 (to `db022ef`) added the two marked done below them; the one of 2026-11-10 (to
`a11083b`) added nothing open; the one of 2026-12-03 (to `9ec88ff`, 1.31.0-rc1) adopted seven
changes in v0.195.0 and added the first six below:

- [x] **Restrict the object stores a backup or restore names itself** (CloudNativePG #12010,
  v0.206.0): an override off the cluster's own stores (another endpoint, or Secrets the cluster's
  stores do not name) needs the label `firebird.cloudnative-firebird.io/object-store-override:
  allowed` on its Secrets. `OBJECT_STORE_OVERRIDES` is `warn` for now (webhook warnings,
  `ObjectStoreOverride` events, a schedule's `status.objectStoreOverride`) or `refuse`.
- [ ] **Make `OBJECT_STORE_OVERRIDES=refuse` the default** after the v0.206.0 deprecation window.
- [x] **A liveness probe that sees a wedged server and hung sidecars** (CloudNativePG #11358,
  v0.196.0): the server's liveness is a round trip to its service manager (any answer of the
  server, a refusal included, is alive), and the segment server's sidecar answers `HEALTH` to
  `fb-agent health`, which the isolation check does not count as contact. The puller and the
  archive follower have no probe: their reads time out, and their long work (a seeding, a large
  segment) would look like a hang.
- [x] **Cancel a switchover in progress** (CloudNativePG #11956, #12040, #12067, v0.197.0):
  `kubectl firebird promote` refuses while a switchover or failover runs; `promote --force` with
  the old primary (or `targetPrimary` set back to it) cancels a switchover still stopping writes:
  its Job is deleted, then the old primary is unfenced, or the switchover completes if the Job had
  promoted the target already.
- [x] **Warn on annotation values that would be ignored** (CloudNativePG #11968, v0.197.0):
  webhook warnings for `reconciliationDisabled`, `reconciliationLoop` and `agent` when set or
  changed, annotation-only updates included; a `ReseedAnnotationIgnored` event for a pod's
  `reseed` with another value than `true` or `volume`.
- [x] **Sign the release images** (CloudNativePG #11971, v0.197.0): keyless Cosign signatures of
  the multi-architecture index and each platform's manifest, build provenance for the image (in
  the registry) and for the Release's manifest and chart; `cosign verify` and
  `gh attestation verify` documented.
- [x] **Diverged replicas after a failover** (CloudNativePG #11251, #12028, v0.201.0): every
  promotion starts a timeline (`<pod>-<epoch> <branch segment>` in the replication directory's
  `timeline` history); the puller compares the timeline of the last segment it holds with the
  primary's (`TIMELINE`), stops at another one (`DIVERGED`), and the operator re-seeds it
  (`ReplicaDiverged`). Not checked: a replica cluster's archive follower.
- [x] **Synchronous standby not ready at the failover** (CloudNativePG's `failoverQuorum`, v0.203.0):
  with `synchronous.failoverQuorum` a failover while no attached standby is ready is held
  (`FailoverHeld`, `status.failoverHeldSince`) until one is ready, then promoted without loss, or
  the primary recovers (`FailoverReleased`); off (the default), the asynchronous election runs and
  the standby is re-seeded, as before.

- [ ] **Export logs over OpenTelemetry** (CloudNativePG #11783, 1.31): the operator's logs, and
  optionally the instances' (`firebird.log`, `replication.log`, the agent's), sent over OTLP (gRPC
  or HTTP, TLS and headers) to a collector named by the standard `OTEL_*` variables: from the
  operator Deployment for its own, from the cluster's `env` / `envFrom` (or a field of its own) for
  the instances', where the agent would tail the server's log files and ship them as structured
  records. Records a collector cannot take in time are dropped; stdout stays as it is.
- [x] **`kubectl firebird upgrade`: a major upgrade's dry run** (v0.204.0): the images' versions
  and ODS (a check Job of the plugin's own), what each volume converts and the free space it needs,
  the time offline (from the database size and the restore drills' speed), the replicas seeded
  again and the spec change; blocks on missing space, a failed or refused check, an upgrade under
  way (and, until v0.205.0 converted them, declarative databases); `--apply` then makes the change.
- [x] **Convert the declarative databases in a major upgrade** (v0.205.0): every database file
  in the data directory is converted (declarative databases, restored files); a replicated
  declarative database carries its sequence on the primary, and the replicas' copies are seeded
  again.

- [x] **Server-side encryption for S3** (CloudNativePG #11775, v0.151.0): `encryption`
  (`AES256` or `aws:kms` with `kmsKeyId`) and `sseCustomerKey` (SSE-C, the key from a Secret) in
  `S3BackupConfiguration`, passed to the `aws` CLI by every Job and container that uploads or
  downloads. The README documents that an SSE-C key must never change.
- [x] **Skip status writes that change nothing** (CloudNativePG #11789, v0.152.0): conditions
  keep their `lastTransitionTime` while their status is unchanged, and the cluster reconcile
  writes its status only when it differs from the stored one.

- [x] **Adopt an orphan primary Lease** (CloudNativePG #11609, v0.134.0): a cluster recreated
  over the resources a deleted one left keeps `<cluster>-lease` without its owner (or with the
  deleted cluster's, for which the garbage collector would remove it later); the operator now
  adopts it and keeps its holder, which it takes as the primary: the instance whose volume held
  the primary's database. (CloudNativePG recreates the Lease when restoring over orphan PVCs; here
  that would make ordinal 0 the primary whatever its volume holds.)
- [x] **Adopt the other leftovers of a recreated cluster** (v0.142.0): when the recreated cluster
  adopts the Lease, it first adopts the StatefulSet, Services, ConfigMaps, Secrets,
  PodDisruptionBudget, NetworkPolicy, CronJobs, Role and RoleBinding with the operator's labels and
  no other controller (never the volumes), so deleting it deletes them too.
- [x] **A recreated cluster keeps the deleted one's settings** (v0.143.0): a StatefulSet the
  cluster does not own (left by a deleted one) no longer pins the first defaults off; segment TLS,
  the primary Lease and pod anti-affinity each follow its pod template where it shows them, and
  take a new cluster's default where it does not (no Lease holder without failover).
- [x] **Fence before the Lease expires** (#11357, v0.137.0): the sidecar fences at the renew
  deadline, two thirds of the duration (10 of 15 s), counted from when the last successful
  renewal was sent, with a check every second that a slow tick cannot hold back; ticks keep
  their interval from the start of the last one. The kind CI checks the fence comes before the
  Lease expires. CloudNativePG's peer probe at the deadline is not copied: the isolation check
  (`contactTimeoutSeconds`) already covers a primary nothing reaches.
- [x] **Bound the segment server's local commands** (#11718, v0.136.0): the segment server's
  and the isolation check's `isql`, `fbsvcmgr` and `gfix` calls to the local server run under
  `timeout`: reads after `LOCAL_QUERY_TIMEOUT_SECONDS` (10 s), changes after
  `LOCAL_COMMAND_TIMEOUT_SECONDS` (60 s). The `nbackup` and file copies stay unbounded.
- [x] **Conditional backup and restore status writes** (#11617, v0.138.0): the backup, restore
  and schedule status writes test the `resourceVersion` of the copy the reconcile read; a refused
  write (422) ends that reconcile without an error, and the terminal events follow the status
  write, so an older copy neither writes an older phase back nor records an event twice.
- [x] **Conditional status writes for users, roles and databases** (v0.139.0): `FirebirdUser`,
  `FirebirdRole` and `FirebirdDatabase` write their status over the version they read, as backups
  do (one helper, utils/status-write.ts); their finalizer patches keep the copy's version current.
- [x] **Generated passwords for `FirebirdUser`** (#11337, v0.140.0): `spec.password` (`mode:
  generate`, `secretName`, `length`, `duration`, `renewBefore`) generates the password into a
  basic-auth Secret the user owns, renewed before it expires when a duration is set; a Secret it
  does not own is never written. CloudNativePG's `criteria` (symbols, no upper case, repeats) are
  not copied: letters and digits need no quoting anywhere.
- [x] **A viewer ClusterRole** (#11684, v0.135.0): `cloudnative-firebird-viewer`, read-only on
  every `firebird.cloudnative-firebird.io` resource, aggregated into `view`, `edit` and `admin`, in
  the install manifest and the chart, with a README section. CloudNativePG's DBA samples (a
  port-forward role, a Role for one Secret) are not copied: `view` already covers what the
  plugin's read-only commands need.

From the sweep of CloudNativePG's main branch to 2026-10-27 (2026-10-28):

- [x] **On-demand backups take the cluster's backup settings** (#11733, v0.141.0):
  `kubectl firebird backup` takes the cluster's `backup.target` (logical and physical) and
  `backup.verify` (logical) along with its `s3`; `--target`, `--verify` and `--no-verify` override
  them one at a time.
