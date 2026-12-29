# cloudnative-firebird

A cloud-native Kubernetes operator for [Firebird SQL](https://firebirdsql.org/) database, written in TypeScript. Inspired by [cloudnative-pg](https://github.com/cloudnative-pg/cloudnative-pg).

## Overview

`cloudnative-firebird` automates the deployment and lifecycle management of Firebird database clusters on Kubernetes. It introduces the `FirebirdCluster` Custom Resource Definition (CRD) and a controller that reconciles cluster state.

### Features

- **Declarative cluster management** via `FirebirdCluster` CRD
- **StatefulSet-based** deployment for stable pod identity and storage
- **Persistent storage** via PersistentVolumeClaims, with online volume expansion when `spec.storage.size` grows
- **Declarative hibernation** (`spec.hibernated`) that scales to zero while keeping data
- **Journal-based asynchronous replication** (Firebird 4, 5 and the 6.0 snapshot, experimental) with replicas seeded without locking the primary, and an optional **synchronous standby** (`mode: sync`)
- **Backups and restores** as Jobs against the primary: `gbak`/`nbackup` through the service manager, logical and physical backups to S3, `FirebirdBackup` / `FirebirdScheduledBackup` / `FirebirdRestore` resources
- **Bootstrap** a new cluster from an S3 backup or by cloning another cluster
- **Declarative users** (`FirebirdUser`, after CloudNativePG's `DatabaseRole`) with Secret-backed passwords, role grants and a reclaim policy; users persist across pod restarts
- **Managed services** (`spec.managed.services`): additional Services (rw / ro / r, LoadBalancer, NodePort) from templates, and turning off the replica Service
- **Image catalogs** (`FirebirdImageCatalog`, `FirebirdClusterImageCatalog`): clusters reference a Firebird major version; editing the catalog rolls them out (or major-upgrades them)
- **Declarative databases** (`FirebirdDatabase`, after CloudNativePG's `Database`): created on every instance of a cluster without replication; on a replicated cluster created on the primary and replicated to every replica, moved by switchovers and failovers, backed up and recovered to a point in time (since v0.185.0 without an annotation); dropped with `reclaimPolicy: delete`
- **Declarative roles** (`FirebirdRole`): a database role and exactly the privileges it holds on tables, views, procedures, functions, packages, sequences and exceptions
- **Automatic failover** (opt-in) to the synchronous standby (no transaction lost) or the most advanced replica; the old primary is re-seeded when it returns
- **Planned switchover** with the `targetPrimary` annotation: no data loss, the other replicas continue without re-seeding
- **Rolling updates with the primary last** (`primaryUpdateStrategy` / `primaryUpdateMethod`, as in CloudNativePG): replicas are restarted one at a time, then the primary is restarted or switched over
- **Replica re-seeding** with a pod annotation (CloudNativePG `unrecoverable`)
- **kubectl plugin** (`kubectl firebird`): status, switchover, restart, fencing, hibernation, re-seeding, backups, `isql`, logs, destroying a replica and support reports
- **Instance fencing** via the `fencedInstances` annotation (CloudNativePG format): the database is shut down, the pod keeps running
- **Lag-aware read-only routing** to replicas via the `<name>-replica` Service (`spec.replication.readOnlyRouting`)
- **Secret-based** SYSDBA password management
- **Automatic service creation** (ClusterIP + headless for StatefulSet DNS)
- **Status reporting** with conditions and phase tracking, and **Kubernetes events** for switchovers, failovers, fencing, re-seeding, rolling updates, backups, restores and users
- **Owner references** for automatic garbage collection of child resources
- **Graceful shutdown** with SIGTERM/SIGINT handling

## Architecture

```
                    ┌─────────────────────┐
                    │  FirebirdCluster CR  │
                    │  (Your manifest)     │
                    └────────┬────────────┘
                             │ watches
                    ┌────────▼────────────┐
                    │  Operator (TS)       │
                    │  - Controller        │
                    │  - Reconcile loop    │
                    └────────┬────────────┘
                             │ creates/manages
          ┌──────────────────┼──────────────────┐
          │                  │                  │
┌─────────▼──────┐  ┌────────▼───────┐  ┌──────▼──────────┐
│  StatefulSet   │  │   Service      │  │  Headless Svc   │
│  (Firebird     │  │  (ClusterIP)   │  │  (Pod DNS)      │
│   instances)   │  │  port 3050     │  │  port 3050      │
└────────────────┘  └────────────────┘  └─────────────────┘
         │
┌────────▼───────┐
│ PersistentVol  │
│ ClaimTemplates │
│ (Firebird data)│
└────────────────┘
```

## Quick Start

### Prerequisites

- Kubernetes cluster (1.24+)
- `kubectl` configured to point at your cluster

### Firebird versions

The operator runs the official [`firebirdsql/firebird`](https://hub.docker.com/r/firebirdsql/firebird)
images (`spec.imageName`; without it the operator's `FIREBIRD_DEFAULT_IMAGE` environment variable,
or `firebirdsql/firebird:latest`, currently 5.0). Replication,
planned switchover, failover, fencing, re-seeding, backups and restores, and point-in-time
recovery (into a running cluster or as a bootstrap) were verified end to end with:

| Image | Server | ODS |
|-------|--------|-----|
| `firebirdsql/firebird:4` | 4.0.7 | 13.0 |
| `firebirdsql/firebird:5` (`latest`) | 5.0.4 | 13.1 |
| `firebirdsql/firebird:6-snapshot` | 6.0.0.2191 (snapshot, commit 4ca39c2) | 14.0 |

CI runs the kind integration tests on each of these images (the operator's
`FIREBIRD_DEFAULT_IMAGE`; failures on the Firebird 6 snapshot are reported without failing the
workflow), in two parallel tracks per image, each on its own kind cluster: "core" (the replicated
cluster's lifecycle: backups, users, switchover, failover, rolling updates, the primary Lease) and
"extended" (segment TLS, synchronous replication, enabling replication later, paused
reconciliation; on the Firebird 6 snapshot, a major upgrade from Firebird 5). The operator runs with `RESYNC_INTERVAL_SECONDS=10` there (default 30), so
the tests move on at the next reconcile. Firebird 6 is not released yet: a snapshot is a development build, and its on-disk structure can
still change before the release. Two Firebird 6 changes matter to the operator, both handled:
the header page layout of ODS 14 (switchover writes the replication sequence there), and header
statistics through the service manager, which Firebird 6 refuses for a database in full shutdown
([ISSUES.md](ISSUES.md), issue 7). Firebird 6 also names journal segments
`<database>_<guid>.journal-<n>`.

#### Changing the Firebird version (major upgrades, v0.89.0)

A Firebird server opens databases of its own major on-disk structure (ODS) only: Firebird 6
(ODS 14) refuses the ODS 13 of Firebird 4 and 5, while Firebird 5 opens Firebird 4's ODS 13.0 as
it is. So a new `spec.imageName` (or, for clusters without one, a new `FIREBIRD_DEFAULT_IMAGE` on
the operator) is checked before the instances get it: an image check Job runs
the current and the new image, creates a scratch database with each and reports its ODS and the
server version (`status.imageCheck`, events `ImageCheckStarted` and `ImageChecked`). The instances
keep their image meanwhile. A check that fails (an image that cannot be pulled, for example) is
reported with an `ImageRefused` warning and its Job is kept: deleting it checks again.

- **Same major ODS** (Firebird 4 to 5, or a patch release): rolled out as usual, the primary last.
- **Newer major ODS** (Firebird 5 to 6): a major upgrade, offline like CloudNativePG's. Every
  instance stops (no failover, no rolling update, scheduled backups suspended; backups, restores,
  users and roles wait), then a Job per instance volume converts it with `gbak`: an init container
  backs up the databases with the old image, the container restores them with the new one, both
  embedded. The security database (users) is converted on every instance; the database on the
  primary (on every instance without replication). Its replication sequence carries over, so the
  journal's segment names continue after the old ones; the replicas' databases are discarded and
  seeded again from the converted primary when the instances start on the new image. Since
  v0.205.0 every other database file in the data directory is converted too: the declarative
  databases (`FirebirdDatabase`) and the files a `FirebirdRestore` wrote. A replicated declarative
  database is converted on the primary with its replication sequence, and the replicas' copies
  are discarded and seeded again, like the cluster database. Each new file
  replaces the old one only once it is complete, and the old files stay in
  `/var/lib/firebird/data/.major-upgrade/` (`database.ods13.fdb`, `security.ods13.fdb`,
  `data-<file>.ods13.fdb`): delete them once the upgrade is verified. Expect free space for the old file, its backup and the new
  file during the conversion.
- **Older major ODS** (Firebird 6 back to 5): refused (`ImageRefused` warning, an `ImageChange`
  condition); the instances keep their image. A database cannot move back to an older ODS: restore
  a logical backup into a new cluster instead.

`status.majorUpgrade` follows the steps (`Stopping`, `Converting`, `Starting`, `Completed`) and the
cluster's phase reads `Upgrading`, with events `MajorUpgradeStarted`, `MajorUpgradeConverting`,
`MajorUpgradeStarting` and `MajorUpgradeCompleted`. A failed conversion (`MajorUpgradeFailed`)
leaves the cluster stopped: `kubectl logs job/<cluster>-major-upgrade-<n> -c backup` (or
`-c restore`) shows why, deleting the Job retries it, and setting `spec.imageName` back to the old
image abandons the upgrade (`MajorUpgradeAbandoned`) as long as no volume was converted. Take a
new base backup after a major upgrade: the journal archive's segments from before it cannot be
replayed onto a database in the new ODS. `kubectl firebird upgrade` shows beforehand what an image change
will do, the space each volume needs and how long the cluster will be offline, and blocks on what
would stop it (see the kubectl Plugin). The kind CI upgrades a replicated cluster with automatic
failover from Firebird 5 to the 6 snapshot and checks the data, a user, replication and the
refusal to go back.

### Install from a Release

Every release carries one install manifest, like CloudNativePG's `cnpg-<version>.yaml`: the CRDs,
the namespace `cloudnative-firebird-system`, the ServiceAccount and RBAC, the admission webhook
and the operator Deployment pinned to the release's image. One apply installs or upgrades it all:

```bash
# the latest release
kubectl apply -f https://github.com/mariuz/cloudnative-firebird/releases/latest/download/cloudnative-firebird.yaml
# a release by version
kubectl apply -f https://github.com/mariuz/cloudnative-firebird/releases/download/v0.207.0/cloudnative-firebird-0.207.0.yaml
```

The manifest is built by `hack/release/bundle.sh` from `config/crds` and `config/deploy` (the
PodMonitor stays out, it needs the Prometheus operator) and attached to the GitHub Release the
Release workflow creates for each version (see Operator images below); the kind CI checks it
applies as a whole. From a checkout, the same in two steps:

### Install with Helm

The chart `charts/cloudnative-firebird` (since v0.118.0) renders the same operator, with values
for the image, the replicas, the environment (`logLevel`, `firebirdDefaultImage`, `segmentTLS`,
`primaryLease`, `extraEnv`), the webhook, resources, scheduling, the PodDisruptionBudget and an
optional PodMonitor (`charts/cloudnative-firebird/values.yaml`). It is pushed to
`oci://ghcr.io/mariuz/charts/cloudnative-firebird` and attached to each release:

```bash
helm install cloudnative-firebird oci://ghcr.io/mariuz/charts/cloudnative-firebird \
  --version 0.207.0 -n cloudnative-firebird-system --create-namespace
# from a checkout
helm install cloudnative-firebird charts/cloudnative-firebird -n cloudnative-firebird-system --create-namespace
```

The CRDs are in the chart's `crds/` directory, so Helm installs them once and does not upgrade
them: before `helm upgrade`, apply the new version's `config/crds` (or the release manifest's
CRDs). `hack/release/chart.sh check` keeps the chart's CRDs equal to `config/crds` and its default
rendering equal to the install manifest (the unit test job runs it); the kind CI installs the
operator from the chart, checks it reconciles and that the webhook works, and upgrades the release.

### Install the CRDs

```bash
kubectl apply -f config/crds/
```

### Deploy the Operator

```bash
kubectl apply -f config/deploy/namespace.yaml
kubectl apply -f config/deploy/serviceaccount.yaml
kubectl apply -f config/deploy/rbac.yaml
kubectl apply -f config/deploy/webhook.yaml
kubectl apply -f config/deploy/deployment.yaml
```

The Deployment runs the operator image of the checked-out version,
`ghcr.io/mariuz/cloudnative-firebird:<version>` (see Operator images below).

The operator runs **two replicas** with leader election, like CloudNativePG's operator:
- **The leader:** only the replica holding the Lease `cloudnative-firebird-operator` in the
  operator's namespace watches and reconciles. The metric `cloudnative_firebird_operator_leader`
  is 1 on it.
- **The webhook:** every replica serves the admission webhook, from the shared certificate Secret.
- **Handover:** a leader that stops releases the Lease, so the other replica takes over at once.
  A leader that crashes, or loses the API server, is replaced once the Lease expires: 15 seconds,
  measured on each replica's own clock.
- **Losing the Lease:** a leader that cannot renew it within 10 seconds exits instead of
  reconciling alongside its successor.

A PodDisruptionBudget keeps one replica through node drains, and the replicas prefer different
nodes. `LEADER_ELECTION=false` runs a single replica without the Lease.

#### Upgrading the operator

Apply the manifests of the new version, CRDs and RBAC first. The operator then rolls each
cluster's instances (replicas first, the primary last) onto the new scripts. While they roll,
instances of the old and new version talk to each other, so each release keeps talking to the one
before. Releases also keep the earlier ones they still have to: since v0.83.0 that means v0.64.0
and later. An operator from before v0.64.0 has to be upgraded to v0.82.0 first, and its clusters
rolled. Its instances send the SYSDBA password in plain text, which current segment servers refuse,
so replicas would stop pulling from an upgraded primary until they had restarted themselves.
Clusters that exist at an upgrade keep what they have: plain segment shipping (pinned since
v0.77.0, moved with `SEGMENT_TLS_MIGRATE`) and a Lease moved by the operator rather than held by
the primary (pinned since v0.87.0; set `failover.primaryLease.enabled: true` to move one, a
rolling update, or `PRIMARY_LEASE_MIGRATE=pinned` on the operator to move them one at a time), and no pod anti-affinity among their instances (pinned since v0.90.0; set
`podAntiAffinity.enabled: true` to add it, a rolling update).

The CI proves this path on every change (the "Operator upgrade" job, since v0.120.0): it installs
the latest release from its install manifest and image on kind, creates a replicated cluster with
automatic failover and data on it, upgrades to the build under test as above, and checks the
cluster comes back `Running` (the primary restarted last if the instances rolled), keeps its rows
on every instance, replicates new ones, and that the operator reconciled without API errors. Since
v0.175.0 it also starts from v0.169.0, the last release before the agent became the default (its
clusters ran the Perl scripts and the segment TLS proxy, or opted into the agent), and checks that
every instance then runs the agent without Perl or the proxy, and that the cluster ConfigMap holds
only what the new version writes. A release is published only once every track passes.

#### Operator images

The operator image is published to `ghcr.io/mariuz/cloudnative-firebird` for `linux/amd64` and
`linux/arm64` by the Release workflow (`.github/workflows/release.yaml`), once CI passed on a
push to `main`:

| Tag | What it is |
|-----|------------|
| `<version>` (e.g. `0.207.0`) | A release: the operator's version (`kubectl firebird version`, `PLUGIN_VERSION` in `operator/src/plugin/cli.ts`), published once, when the version first reaches `main`, together with the git tag `v<version>` and the GitHub Release carrying the install manifest. `config/deploy/deployment.yaml` pins it, so a checkout of a release deploys that release; `hack/release/version.sh` checks both agree (also a unit test), and that ROADMAP.md has an entry marked with the version: the GitHub Release's notes are that entry (`hack/release/notes.sh`), the image with its digest and the install commands (since v0.129.0). |
| `latest` | The current `main`, published on every push that passed CI. |
| `sha-<commit>` | The build of one commit of `main`. |

The git tag is created by the workflow, not by hand: a change to the operator bumps the version
(and the manifest's tag), and the merge to `main` publishes it. A version that is tagged already is
not built again, so a push to `main` without a bump only moves `latest`. Pull requests build the
image for both platforms without publishing it. Running the workflow on demand (for a tag, or
`main`) publishes that version's image again, `latest` and the Release's manifest included. The image is pulled with
`imagePullPolicy: IfNotPresent`; the kind CI builds `cloudnative-firebird:ci` from the checkout and
substitutes it. What the operator runs from its own image (the agent's binary, the primary Lease holder)
uses the image of the running operator, whatever tag it was deployed with.

**Signatures and provenance** (since v0.197.0, CloudNativePG #11971). Every published image, its
multi-architecture index and each platform's manifest, is signed with Cosign (keyless, Sigstore)
by the release workflow, and has a build provenance attestation in the registry; the Release's
manifest and chart have provenance too:

```bash
cosign verify ghcr.io/mariuz/cloudnative-firebird:0.197.0 \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity-regexp '^https://github.com/mariuz/cloudnative-firebird/\.github/workflows/release\.yaml@'
gh attestation verify oci://ghcr.io/mariuz/cloudnative-firebird:0.197.0 -R mariuz/cloudnative-firebird
gh attestation verify cloudnative-firebird-0.197.0.yaml -R mariuz/cloudnative-firebird
```

### Read-only Access for Users (v0.135.0)

The install manifest and the Helm chart include the ClusterRole `cloudnative-firebird-viewer`.
It allows `get`, `list` and `watch` on every resource of the `firebird.cloudnative-firebird.io`
group, with their status: clusters, backups, schedules, restores, users, roles, databases and
image catalogs, including resources a later release adds. It grants nothing else, so no Secrets,
no `pods/exec` and no writes. Its labels aggregate it into Kubernetes' built-in `view`, `edit` and
`admin` ClusterRoles (as CloudNativePG's `cnpg-viewer-role` does), so a user who holds one of these
in a namespace can read that namespace's Firebird resources without another binding:

```bash
# read-only on everything a namespace holds, the Firebird resources included: what
# kubectl firebird status, backups, logs and report need
kubectl create rolebinding dba-view --clusterrole=view --user=jane -n default
# only the Firebird resources, for a dashboard's service account
kubectl create rolebinding fb-dashboard --clusterrole=cloudnative-firebird-viewer \
  --serviceaccount=monitoring:dashboard -n default
```

The plugin's commands read the instance pods, their logs, the StatefulSet, Services, PVCs and
events as well. `view` covers those, but `cloudnative-firebird-viewer` alone does not. `report`
also reads the operator's log in `cloudnative-firebird-system`, which needs `view` in that
namespace. Neither role allows the commands that change something, such as `promote`, `fence`,
`backup` or `isql`. The kind CI checks the aggregation and the permissions of both bindings.

### Write Access for Users (v0.195.0)

The ClusterRole `cloudnative-firebird-editor` (as CloudNativePG's `cnpg-editor-role`) allows
`create`, `update`, `patch` and `delete` on the namespaced resources: clusters, backups, schedules,
restores, users, roles, databases and image catalogs. It does not cover their status, which only
the operator writes, or the cluster-wide image catalogs. Its labels aggregate it into the built-in
`edit` and `admin` ClusterRoles, so a namespace's editors can manage its Firebird resources:

```bash
# a CI or GitOps service account managing the Firebird resources of one namespace
kubectl create rolebinding fb-deployer --clusterrole=cloudnative-firebird-editor \
  --serviceaccount=ci:deployer -n default
```

**Writing these resources reaches the namespace's Secrets.** The operator's Jobs read the Secrets
a resource names, with the cluster's service account, whoever wrote the resource. Write access to
`FirebirdUser`, `FirebirdBackup`, `FirebirdScheduledBackup` or `FirebirdRestore` therefore amounts
to using any Secret of the namespace whose name is known (CloudNativePG documents the same for its
`DatabaseRole`):

- **A `FirebirdUser`'s `passwordSecret`** becomes that user's password. Its status also tells a
  missing Secret from a missing key.
- **A backup's, a schedule's or a restore's own object store** (`s3`, `azureBlob`, `gcs`) takes an
  `endpoint` and Secrets of its own. The Job sends the backup to that endpoint, and with it an
  Azure SAS token or an SSE-C key as they are, and the access token a GCS key obtains from Google
  (valid for about an hour). An S3 secret key or an Azure account key only signs the requests and
  is not sent.

The built-in `edit` and `admin` roles already read and write the namespace's Secrets, so the
aggregation gives their holders nothing new. Bind `cloudnative-firebird-editor` on its own only to
whoever may read the namespace's Secrets.

**Object stores a backup or restore names itself (v0.206.0).** A `FirebirdBackup`,
`FirebirdScheduledBackup` or `FirebirdRestore` (including a restore's `pointInTime.journal*`) may
use its own `s3`, `azureBlob` or `gcs` freely as long as it stays on the cluster's own stores:

- the endpoint is one the cluster's spec uses for a store of the same kind (its backups, journal
  archive, replica source or bootstrap). Without `endpoint` this is AWS for S3, the storage
  account's Blob endpoint for Azure, and Google's API for GCS;
- each Secret it names (`secretRef`, `sseCustomerKey`) is one those stores name too.

The bucket, container and prefix may differ: the credentials decide where they may write.

Anything else needs an opt-in on each Secret it names. Whoever may label a Secret may already read
it:

```bash
kubectl label secret other-store-creds firebird.cloudnative-firebird.io/object-store-override=allowed
```

An override off the cluster's endpoints that names no Secret has no opt-in. Its requests would carry
the pods' own credentials (workload identity) to that endpoint.

The operator's `OBJECT_STORE_OVERRIDES` (chart value `objectStoreOverrides`) decides what happens
to an override that is not allowed:

- **`warn`, the default in v0.206.0 (a deprecation window).** The webhook admits the resource with a
  warning. The operator runs it and records an `ObjectStoreOverride` warning event; a schedule also
  shows the reason in `status.objectStoreOverride`.
- **`refuse`.** The webhook denies the resource. The operator fails a backup or a restore. It
  suspends a schedule's CronJob and its restore drills until the override is allowed; `spec.suspend`
  stays the user's.

A later release makes `refuse` the default. Label the Secrets of the overrides you keep before
then.

### Create a Firebird Cluster

```bash
# Create the superuser secret
kubectl apply -f config/samples/secret.yaml

# Create a minimal Firebird cluster
kubectl apply -f config/samples/firebirdcluster_minimal.yaml
```

Check the cluster status:

```bash
kubectl get firebirdclusters
kubectl describe firebirdcluster my-firebird-cluster
```

`kubectl get` shows each cluster's age, instances, ready instances, phase and primary pod (with
replication), and
with `-o wide` the image the instances run, the last successful backup and the phase's reason
(since v0.127.0). Backups list their type, phase and location (`-o wide`: the error), and
scheduled backups their schedule, type, suspension, last and next times.

Connect to the database (port-forward for local testing):

```bash
kubectl port-forward svc/my-firebird-cluster 3050:3050
```

### kubectl Plugin (v0.93.0)

`kubectl firebird` is a kubectl plugin for cluster status and day-2 actions, like CloudNativePG's
`kubectl cnpg`. It edits the same annotations and fields described below; the operator does the
work. It uses kubectl's kubeconfig and current context, or `-n` and `--context`.

Install it from a checkout. It needs Node.js 22; `npm link` puts `kubectl-firebird` on the PATH,
where kubectl finds it:

```bash
cd operator && npm ci && npm run build && npm link
kubectl plugin list | grep firebird
```

| Command | What it does |
|---|---|
| `kubectl firebird version [--operator-namespace ns]` | The plugin's version, and the operator's from its Deployment's image tag (with the ready replicas and the Deployment), with a warning when the two differ. Since v0.131.0 for the operator's. |
| `kubectl firebird status my-cluster` | Shows the phase, the primary, the replication settings, the declarative databases, any switchover, replica cluster or upgrade, and the fenced instances. Lists every instance with its role, readiness, node, last applied segment and lag, then the latest backups, the backup schedules and any conditions that are not met. |
| `kubectl firebird promote my-cluster 2` | Planned switchover to `my-cluster-2` (the `targetPrimary` annotation). While a switchover or failover is in progress it refuses, instead of queueing a second one (since v0.197.0). |
| `kubectl firebird promote --force my-cluster 0` | Cancels the switchover from `my-cluster-0` still stopping writes (phase `Stopping`), CloudNativePG's `promote --force` (since v0.197.0): the operator deletes the switchover Job and brings `my-cluster-0` back online, unless the Job had promoted the target already, in which case the switchover completes. Setting `targetPrimary` back to the old primary does the same. Once the target is promoted (phase `Promoting`) it cannot be cancelled. |
| `kubectl firebird restart my-cluster [instance]` | Rolling restart with the primary last (`kubectl.kubernetes.io/restartedAt` on the pod template), or deletes one instance's pod. |
| `kubectl firebird fence on\|off my-cluster 1\|all` | Edits the `fencedInstances` annotation. Lifting one instance out of `all` keeps the others fenced. |
| `kubectl firebird hibernate on\|off my-cluster` | Sets `spec.hibernated`. |
| `kubectl firebird maintenance on\|off my-cluster [--no-reuse-pvc]` | Opens or closes a node maintenance window (`spec.nodeMaintenanceWindow.inProgress`): the PodDisruptionBudget is removed while it lasts. With `--no-reuse-pvc` (`reusePVC: false`, v0.105.0), an unschedulable replica gets a new volume. Since v0.103.0. |
| `kubectl firebird reseed my-cluster 1` | Re-seeds a replica (the `reseed` pod annotation). The primary is refused. |
| `kubectl firebird backup my-cluster [--type logical\|physical\|volumeSnapshot] [--level n] [--snapshot-class c] [--name n] [--database d] [--target primary\|prefer-standby] [--verify\|--no-verify]` | Creates a `FirebirdBackup`, to the cluster's `backup.s3` when it has one; `--database` backs up a `FirebirdDatabase` (logical). It takes the cluster's `backup.target` (logical and physical) and `backup.verify` (logical) too, as its scheduled backups do (since v0.141.0); `--target`, `--verify` and `--no-verify` override them. |
| `kubectl firebird backups my-cluster` | The cluster's backups, newest first: type (and nbackup level), phase (verified), start and duration, the database (a `FirebirdDatabase`'s or the cluster's) and the location or error. Since v0.102.0. Then the cluster's `FirebirdScheduledBackup`s: schedule, type, suspension, when the operator last checked them, the last success and the next run (since v0.128.0; `kubectl firebird status` shows the same table). |
| `kubectl firebird schedule on\|off my-cluster nightly` | Resumes or suspends one of the cluster's `FirebirdScheduledBackup`s (`spec.suspend`); a suspended schedule takes no backups and shows no next run. Since v0.130.0. |
| `kubectl firebird restore my-cluster my-backup [--target file.fdb] [--name n]` | Creates a `FirebirdRestore` of a completed backup into a new file on the primary (`restore-<name>.fdb` unless `--target`); the cluster database is never replaced. A running, failed or another cluster's backup is refused, and so is a volume snapshot (a new cluster bootstraps from it). Since v0.102.0. |
| `kubectl firebird bench my-cluster [--clients 4] [--transactions 1000] [--database d] [--keep] [--name n]` | A load test, like CloudNativePG's `kubectl cnpg pgbench`. A Job in the cluster's image connects through the primary Service as SYSDBA. Each client is an `isql` session running its transactions, each an insert, an update and a read on the table `KF_BENCH`. The Job then prints the transactions, the elapsed time, the transactions per second and the average latency (`kubectl logs job/<name>`). The table is created first and dropped afterwards unless `--keep`. The run fails on any failed statement or a missing row. It runs against the cluster database, or a `FirebirdDatabase` with `--database`. Since v0.104.0. |
| `kubectl firebird isql my-cluster [--replica\|--instance 1] [-- isql args]` | Runs `isql` in the `firebird` container (`kubectl exec`; `-it` from a terminal, so a script can be piped in) as SYSDBA, through the container's credentials. |
| `kubectl firebird logs my-cluster [--instance 1] [--container c] [--tail n] [-f]` | The logs of every instance at once, each line prefixed with its pod (`kubectl logs -l ... --prefix`), or of one instance. The `firebird` container by default; `--container` takes a sidecar or init container (`replication-init`, `segment-server`, ...). Since v0.99.0. |
| `kubectl firebird destroy my-cluster 2` | Deletes a replica's pod and volume; the operator creates a new volume and seeds it from the primary (the `reseed=volume` annotation, see Re-seeding a Replica). The primary, clusters without replication (the instance would come back empty) and hibernated clusters are refused. Since v0.99.0. |
| `kubectl firebird upgrade my-cluster --image ref \| --major n [--apply] [--rate MiB/s] [--timeout s]` | A dry run of a Firebird version change, then `--apply` to make it (since v0.204.0). It runs the image check of its own in a Job (both images, the server version and the on-disk structure, ODS, of a database each creates) and says what the change does: a rolling update for the same major ODS, a refusal for an older one, and for a newer one the major upgrade. For a major upgrade it measures every instance volume (`kubectl exec`: the free space and the size of each database) and lists what each volume converts (the database on the primary, or on every instance without replication, the other database files and the security database) with the space it needs (a gbak backup and the new file, besides the old file kept), the time the cluster is offline (the conversion at the speed of the newest successful restore drill of the cluster, else 20 MiB/s or `--rate`), the replicas seeded again, and the spec change. It counts every database file of the data directory the conversion takes (declarative databases and restored files, since v0.205.0), not a replica's copies of the replicated ones. It blocks on a volume without the space, a major upgrade still under way, and a failed or refused check; it warns about what the operator would wait for (a switchover, a fenced primary, paused reconciliation) and about volumes it could not measure. A dry run exits 1 when something blocks; `--apply` then refuses. A cluster with `spec.imageCatalogRef` gives `--major` (`imageCatalogRef.major` changes to the catalog's entry), others `--image` (`spec.imageName`). |
| `kubectl firebird report my-cluster [-o dir] [--operator-namespace ns] [--no-logs]` | Writes a support bundle to a new directory (`report-<cluster>-<time>` by default): the status report; `versions.txt` with the plugin's, the operator's and the Kubernetes server's versions and the images the instances run (since v0.132.0); the cluster, StatefulSet, pods, Services, PVCs, backups, schedules and databases as YAML; the cluster's events; every container's log of each instance; and the operator's log lines about the cluster (from `cloudnative-firebird-system` by default). Secrets are never read, literal credentials in environment variables (e.g. the default `masterkey`) are redacted and `managedFields` left out. What cannot be read (RBAC, a missing CRD) is listed in `errors.txt`. Since v0.99.0. |

An instance is named by its pod name or its ordinal. Wrong arguments exit with 2 and API errors
with 1, showing the API server's message.

**Testing.** Unit tests cover the argument parsing, the status report, every command and its
refusals, the report's files and redaction. The kind CI puts the plugin on the PATH, reads the
status of the replicated cluster, runs `isql` on its primary and a replica, takes a backup,
fences and unfences a replica, runs a load test, opens and closes a maintenance window, lists the backups and
restores one into a new file, reads the
instances' logs, writes and checks a report, and destroys a replica (the volume re-creation step).
The Firebird 6 run checks the major upgrade from Firebird 5 with `kubectl firebird upgrade`: the
dry run's versions, volumes (with a replicated declarative database) and estimate, the cluster
unchanged and its check Job gone, then `--apply` starting the upgrade.

### Web Administration with fbadmin

[fbadmin](https://github.com/mariuz/fbadmin), a web UI for Firebird, has an example that runs it
next to a cluster this operator manages: [`deploy/k8s-operator`](https://github.com/mariuz/fbadmin/tree/main/deploy/k8s-operator).
It contains a `FirebirdCluster` (one Firebird 5 instance with a superuser Secret and the database
`demo.fdb`) and an fbadmin Deployment. fbadmin registers the cluster's primary Service at startup
from a ConfigMap, reading the password from the cluster's `superuserSecret`, so the database is
ready to browse without typing anything into the UI. The replica Service (`<cluster>-replica`)
can be registered as a second, read-only server.

```bash
# the operator, as in Deploy the Operator above, then from a checkout of fbadmin:
kubectl apply -k deploy/k8s-operator
kubectl -n fbadmin-demo wait pod/fbcluster-0 --for=condition=Ready --timeout=300s
kubectl -n fbadmin-demo port-forward svc/fbadmin 5050:80   # http://127.0.0.1:5050
```

fbadmin's CI (`.github/workflows/k8s-operator.yml`) runs the example end to end on kind against
this operator (built at a pinned commit; the published `ghcr.io/mariuz/cloudnative-firebird:<version>`
images, see Operator images, can replace that build). The operator creates the cluster, and
fbadmin connects, creates a table and reads it back.

## FirebirdCluster CRD Reference

Invalid specs are rejected when they are applied: the CRDs carry OpenAPI constraints and CEL
validation rules (`x-kubernetes-validations`) for the same checks the operator runs on every
reconcile, e.g. mutually exclusive bootstrap sources, cron schedules, physical backups to S3 without replication,
restore paths outside the data directory, `sync` replication with one instance, shrinking `storage.size` and
immutable `clusterName` / `username` fields. The operator still
validates each reconcile (for objects created before an upgrade) and reports `Degraded`.
`hack/crd-validation/test.sh` checks the rules against an API server.

The **admission webhook** (`config/deploy/webhook.yaml`, served by the operator) adds the checks
that need other objects. It **refuses**:

- a `FirebirdRestore` whose target is the cluster database;
- a new `FirebirdRestore` whose target file already exists on the primary (asked from its segment
  server, or the backup file server without replication; admitted when it does not answer within
  1.5 seconds, and the operator asks again before it creates the restore Job);
- a restore from a `FirebirdBackup` that does not exist or failed;
- a restore whose `restoreType` does not match its backup;
- a point-in-time restore whose source cannot be used (not a physical backup, no journal archive);
- the few spec checks the CRD rules cannot express, e.g. `WireCrypt` settings with
  `tls.enabled`, or a fencing annotation naming other clusters' instances.

It **warns** without refusing (objects may be applied in any order) about:

- a `FirebirdCluster` that does not exist yet or is hibernated;
- missing Secrets (superuser, S3 credentials, a user's password and its key);
- a clone source that does not exist;
- a backup a restore waits for.

Updates are only checked when the spec (or, on a cluster, the annotations) changes.

The operator creates the webhook's certificates itself, with no cert-manager needed: a CA and a
serving certificate in the Secret `cloudnative-firebird-webhook-cert`, renewed 30 days before
they expire, with the CA put into the webhook configuration's `caBundle`. The webhook's
`failurePolicy` is `Ignore`, so objects are still admitted while the operator is down and checked
when it reconciles. `WEBHOOK_ENABLED=false` on the operator Deployment turns it off.

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdCluster
metadata:
  name: my-cluster
  namespace: default
spec:
  # Number of Firebird instances (required, 1-10)
  instances: 1

  # Docker image (defaults to firebirdsql/firebird:latest)
  imageName: firebirdsql/firebird:latest

  # Reference to Secret containing SYSDBA password (key: "password")
  superuserSecret:
    name: my-firebird-secret

  # Storage configuration (required)
  # Growing size expands existing PVCs in place (needs allowVolumeExpansion
  # on the StorageClass); shrinking is rejected by the API server.
  storage:
    size: 1Gi
    storageClass: standard   # optional

  # Container resource requests/limits (optional)
  resources:
    requests:
      cpu: "100m"
      memory: "256Mi"
    limits:
      cpu: "500m"
      memory: "512Mi"

  # Scheduled backups (optional): see "Backups and Restores" below
  backup:
    enabled: true
    schedule: "0 2 * * *"

  # Prometheus monitoring (optional); podMonitorRelabelings and podMonitorMetricRelabelings
  # (CloudNativePG's) go onto every endpoint of the PodMonitor
  monitoring:
    enablePodMonitor: true

  # Free text shown by kubectl firebird status (optional)
  description: "Orders database, owned by the shop team"

  # The PodDisruptionBudget of a cluster of several instances (optional, default true):
  # false lets node drains evict any instance
  enablePDB: true

  # Database file created on each instance's PVC (optional, defaults to mydb.fdb)
  databaseName: mydb.fdb

  # Additional container environment variables (optional)
  env:
    - name: TZ
      value: UTC
```

### Instance Runtime

Instances run the official [`firebirdsql/firebird`](https://github.com/FirebirdSQL/firebird-docker)
image. The PVC is mounted at the image data directory `/var/lib/firebird/data`, where the
entrypoint creates `databaseName` on first start and runs `bootstrap.initSql`. The superuser
Secret sets the SYSDBA password (`FIREBIRD_ROOT_PASSWORD`) and is exposed to client tools as
`ISC_USER`/`ISC_PASSWORD`, and `config.settings` are applied through `FIREBIRD_CONF_<key>`
environment variables, so changing them rolls the pods. Sweep and diagnostics Jobs connect to
the primary instance by its headless-Service name (like backups, and updated after a switchover or
failover) instead of mounting the instance PVC; diagnostics
use online validation (`fbsvcmgr action_validate`), which works while clients are connected.

**Init SQL from Secrets and ConfigMaps** (v0.108.0, CloudNativePG `postInitSQLRefs`).
`bootstrap.initSqlRefs` lists keys of Secrets and ConfigMaps holding SQL scripts, so passwords
(`CREATE USER ... PASSWORD`) and long schemas stay out of the cluster spec. When the cluster
database is created they run after `bootstrap.initSql`: the Secrets' keys first, then the
ConfigMaps', each list in its order. A projected volume (mode 0440) holds them as numbered files;
without replication the image's entrypoint runs them, with replication the replication init
container of the first primary does (the replicas are seeded from it). The operator creates the
instances only once every referenced key exists (a `ReconcileFailed` event names the missing ones);
the references are optional in the volume, so the Secrets and ConfigMaps may be deleted after the
bootstrap.

```yaml
spec:
  bootstrap:
    initSql: "CREATE TABLE app (id INTEGER PRIMARY KEY); COMMIT;"
    initSqlRefs:
      secretRefs:
        - { name: app-users, key: users.sql }    # CREATE USER app PASSWORD '...'; COMMIT;
      configMapRefs:
        - { name: app-schema, key: schema.sql }
```

### Security Contexts

The official image runs the Firebird server as root, so by default the instance pods meet the
`baseline` Pod Security Standard and drop what they can (CloudNativePG 1.28
`podSecurityContext` / `securityContext`). With `runAsFirebirdUser: true` every instance
container runs as the image's `firebird` user instead, and the pods meet `restricted`:

| | Instance pods (default) | Instance pods (`runAsFirebirdUser: true`) | Operator Jobs (backups, restores, archive, maintenance, fencing, switchover, users) |
|---|---|---|---|
| user | root (image default) | `firebird` (uid 84), `runAsNonRoot`, `fsGroup` 84 | `firebird` (uid 84), `runAsNonRoot` |
| capabilities | all dropped except `CHOWN`, `DAC_OVERRIDE` (the server's firebird-owned lock directory), `FOWNER` (init scripts) | all dropped | all dropped |
| privilege escalation | no | no | no |
| seccomp | `RuntimeDefault` | `RuntimeDefault` | `RuntimeDefault` |
| Pod Security Standard | `baseline` | `restricted` | `restricted` |

The image entrypoint applies `FIREBIRD_CONF_*` settings by editing `/opt/firebird/firebird.conf`,
which only root may write: with `runAsFirebirdUser` a first init container (`firebird-home`) copies
`/opt/firebird` (about 45 MB) into an `emptyDir` that the Firebird container mounts there, and the
init scripts no longer `chown` (everything they write is the firebird user's). Turning it on rolls
the instances; the volume becomes group-owned by `fsGroup` 84 (on storage that supports
`fsGroup`; local-path volumes are world-writable). Verified with operator-generated pods on
Firebird 5: seeding, journal shipping, switchover, failover, synchronous replication and
point-in-time recovery, with the server process running as uid 84.

`spec.podSecurityContext` and `spec.securityContext` are merged over the instance defaults, e.g.
to add `supplementalGroups` or use a different `fsGroup`:

```yaml
spec:
  podSecurityContext:
    fsGroup: 2000
  securityContext:
    readOnlyRootFilesystem: false
```

Changing them (and upgrading from a version without these defaults) rolls the instances.

### Encryption in Transit

Firebird has no TLS listener. Client connections are encrypted by Firebird's own wire protocol
(WireCrypt), with a session key from the Srp authentication. Firebird 4 and later already require
it on the server by default (`WireCrypt = Required`, `AuthServer = Srp256`), so a client that does
not encrypt is refused. With operator-generated pods on Firebird 4.0.7, 5.0.4 and the 6.0
snapshot, an unencrypted client gets "Incompatible wire encryption levels" and others negotiate
ChaCha64.

```yaml
spec:
  tls:
    enabled: true   # WireCrypt = Required and WireCryptPlugin = ChaCha64, ChaCha
```

`tls.enabled` makes it strict: only the ChaCha64 and ChaCha plugins are offered, not the RC4-based
Arc4, so a client that can only use Arc4 (e.g. Firebird 3) is refused. `config.settings` that would
weaken it (another `WireCrypt`, or `Arc4` in `WireCryptPlugin`) are rejected. `tls.secretName` and
`tls.issuerRef` are deprecated and ignored: earlier versions mounted a certificate (and created a
cert-manager Certificate) that Firebird never read; a `TLSCertificateIgnored` event says so.

Journal segment shipping, seed copies between instances and backup files copied through the
segment server travel as plain TCP inside the cluster unless `segmentTLS` is enabled (below); `networkPolicy.enabled`
restricts the segment port to the cluster's own pods and Jobs, and the operator. Requests to the segment server are signed with
the SYSDBA password (HMAC-SHA256 over the request, its time and a nonce) instead of carrying it,
so the password never crosses the network and a captured request cannot be replayed or altered.
Replies and transferred bytes are not signed; segment TLS (below) encrypts them. Since v0.83.0
segment servers accept signed requests only: the plain password that clients before v0.64.0 sent
is refused (`ERR unauthorized (unsigned)`), so upgrades must start from v0.64.0 or later (see
*Upgrading the operator*).

#### Segment TLS

Full guide with diagrams, the reasons for it, switching an existing cluster and troubleshooting:
[docs/segment-tls.md](docs/segment-tls.md).

```yaml
spec:
  segmentTLS:
    enabled: true   # the default for new clusters
```

Since v0.77.0 this is the default for **new** clusters (since v0.172.0 on any Kubernetes version;
before, from 1.29 only, for the proxy sidecar it needed then): the operator writes
`segmentTLS.enabled` into a new cluster's spec on its first reconcile (`true`) and records a
`SegmentTLSDefaulted` event. Clusters created by an earlier
version are pinned to `false`, so an upgrade changes nothing for them; set `enabled: true` to move
one over. A cluster recreated over the StatefulSet a deleted cluster of its name left (orphan
propagation) is not taken for an old one: since v0.143.0 it keeps what that StatefulSet runs, here
and for the primary Lease and pod anti-affinity defaults, so its instances are not restarted.
The operator's `SEGMENT_TLS_DEFAULT` (`auto`, `true`, `false`) changes the default.
Since v0.79.0 the operator can move pinned clusters itself, one idle cluster at a time:
`SEGMENT_TLS_MIGRATE=pinned` moves the clusters it pinned (annotation
`firebird.cloudnative-firebird.io/segment-tls-migration: pinned`), `all` every cluster with
`enabled: false`. Annotate a cluster with `skip` to keep it out (docs/segment-tls.md).
`SEGMENT_TLS_REQUIRED=true` (v0.84.0) refuses plain segment shipping: admission denies a cluster
created with `enabled: false` or switched to it, and a cluster still plain gets a `SegmentTLS: False`
condition, a `SegmentTLSRequired` event and `firebird_cluster_segment_tls 0` until it is moved.

With `segmentTLS.enabled`, every segment server connection (journal segments, seed copies, backup
files, the operator's lag and health checks) is carried over mutual TLS 1.3. The Firebird images
have no TLS tooling; the Rust agent (below) does it: the segment server accepts mutual TLS on the
segment port (3051), and plain text on localhost only for the pod's own clients (the Lease holder);
the puller, the replication init and the programs of the backup, restore and failover Jobs
connect over TLS themselves, with the certificates mounted into their containers. The operator
connects over TLS itself. Until v0.171.0 a proxy sidecar (`segment-tls`) carried the bytes for
the clients that had no TLS of their own; there is none now.

The operator creates a CA per cluster and one certificate signed by it (client and server use) in
the `<cluster>-segment-tls` Secret, owned by the cluster. It renews the certificate 30 days before
it expires and the CA a year before; the agent loads renewed files without a restart. Pods mount
the certificate, its key and the CA certificate, never the CA's key. A peer is authenticated by its
certificate's chain to the cluster's CA, so only the cluster's own pods and Jobs (and the operator)
are accepted; signed requests (above) still apply on top.

Switching `segmentTLS` on or off is a template change: the rolling update restarts every instance,
the primary last. Replication goes on meanwhile: the operator lists the instances still serving in
plain text in the `<cluster>-segment-tls-peers` ConfigMap, the clients connect to those in plain
text, and the servers accept plain connections until 5 minutes after the last instance switched. Then
only TLS is accepted. The operator reaches each instance in the mode its pod runs.
Managing the Secret needs `create` and `update` on Secrets in the operator's ClusterRole
(`config/deploy/rbac.yaml`).

### Status Fields

| Field | Description |
|-------|-------------|
| `phase` | Current cluster phase: `Creating`, `Running`, `Updating`, `Degraded`, `Deleting`, `Paused`, `Hibernated` |
| `instances` | Configured number of instances |
| `readyInstances` | Number of ready instances |
| `instanceNames` | The instance pods, in order (since v0.119.0) |
| `lastSuccessfulBackup`, `lastFailedBackup`, `firstRecoverabilityPoint` (and `…ByMethod` per type) | From the cluster's `FirebirdBackup` resources: the latest completed and failed backups, and the oldest completed backup still present, the earliest point a restore can go back to (CloudNativePG's; since v0.123.0). Updated as a backup completes, fails or is deleted (since v0.125.0), not only at the resync. `kubectl firebird status` shows them as `Backups:`, and each schedule's next run |
| `writeService`, `readService` | The Service clients write through (the primary's), and the one read-only clients use: `<name>-replica` with replication (unless `managed.services.disabledDefaultServices` turns it off), else the primary's again (since v0.119.0) |
| `conditions` | Standard Kubernetes status conditions (`Ready`, `Progressing`, `Degraded`), each with the `observedGeneration` it was computed for |
| `observedGeneration` | The cluster's `metadata.generation` the status and its conditions reflect (since v0.195.0) |
| `replicationStatus` | Primary pod, number of active replicas, and with read-only routing the `readRoutablePods` and `laggingReplicas` |
| `volumes` | Per-PVC requested size, capacity and expansion state (`Ready`, `Resizing`, `ResizeFailed`, `ShrinkRejected`) |
| `rollingUpdate` | With replication: the StatefulSet revision being rolled out, the outdated instances and the current step |

Since v0.152.0 (CloudNativePG #11789) a condition keeps its `lastTransitionTime` while its status
stays the same (a new reason or message is not a transition), and the operator writes the status
only when it changed. A resync of a cluster where nothing happened makes no write and no watch
event, so `kubectl get firebirdcluster -w` prints a cluster only when its status changes.

Since v0.195.0 (CloudNativePG #11560) the status and every condition carry `observedGeneration`:
the generation of the spec the reconcile that computed them read. After a spec change, a `Ready`
condition with an older `observedGeneration` is the previous spec's, so a deployment can wait for
the new one:

```bash
kubectl wait firebirdcluster/db --for=jsonpath='{.status.observedGeneration}'="$(kubectl get firebirdcluster db -o jsonpath='{.metadata.generation}')"
kubectl wait firebirdcluster/db --for=condition=Ready
```

### Hibernation

Set `spec.hibernated: true` to stop a cluster without losing data: the StatefulSet is
scaled to zero, backup/sweep/diagnostics/journal-archive CronJobs are suspended, and the
PodDisruptionBudget is removed so node drains are not blocked. PVCs, Services and
configuration are retained, and the cluster reports the `Hibernated` phase. Set it back
to `false` to resume with the same volumes.

```bash
kubectl patch firebirdcluster my-cluster --type merge -p '{"spec":{"hibernated":true}}'
```

### Node Maintenance Window (v0.103.0)

A cluster of several instances has a PodDisruptionBudget (`<name>-pdb`, one instance available),
which keeps a drain from evicting the last instance (`spec.enablePDB: false`, CloudNativePG's
`enablePDB`, does without it altogether, since v0.119.0). For maintenance that drains every node in
turn, open a window, like CloudNativePG's `nodeMaintenanceWindow`:

```yaml
spec:
  nodeMaintenanceWindow:
    inProgress: true     # false (or removing it) ends the window
```

`kubectl firebird maintenance on|off my-cluster` sets it. While the window is open the
PodDisruptionBudget is removed, so drains evict the instances. A replica comes back on another
node with its volume, where the storage allows it. A primary evicted is a primary lost: with
automatic failover a replica is promoted, otherwise the cluster waits for it. `status.nodeMaintenance`,
the `NodeMaintenanceStarted` and `NodeMaintenanceEnded` events, and `kubectl firebird status`
show the window.

**New volumes (`reusePVC: false`, v0.105.0).** A replica's volume may be tied to the node being
drained, as with local storage, so its pod cannot be scheduled anywhere else. With
`nodeMaintenanceWindow.reusePVC: false` (`kubectl firebird maintenance on my-cluster
--no-reuse-pvc`), a replica pod that stays unschedulable for 30 seconds while the window is
open gets a new volume:
- The operator runs its volume re-creation (the `reseed=volume` annotation, see Re-seeding a
  Replica): the claim and the pod are deleted, and the new instance is seeded from the primary.
- The `MaintenanceVolumeRecreation` event reports it.
- Only replicas of replication clusters are re-created. A primary fails over first, and an
  instance without replication would come back with an empty database; the plugin refuses that.
- The default, `true`, keeps the volumes.

### Replication (experimental)

> **Experimental.** On Firebird 5.0.4 (`firebirdsql/firebird:5`) a database that publishes to a
> replication journal can hang when several clients connect, commit and disconnect concurrently
> (one connection per transaction). Applications using connection pools were not affected in
> testing. See [ISSUES.md](ISSUES.md), issue 1, before enabling replication in production.

With `spec.replication.enabled: true` (asynchronous mode), instance 0 is the primary and the
other instances are read-only replicas:

- The primary's init container creates the database offline with publication enabled, runs
  `bootstrap.initSql`, and keeps an **offline bootstrap seed** (a file copy taken before the
  server starts). Full journal segments are archived on the primary's volume.
- Two sidecars ship segments: `segment-server` serves the local archive and seed copies, and
  `segment-puller` fetches new segments from the current primary into the replica's
  `journal_source_directory`. They run the Rust agent (below), sign their requests with
  the SYSDBA password (the password itself is not sent), and never open a live database file directly (all access goes through the
  local server).
- A new replica is seeded from a **ready replica** (locked through that replica's server), or
  from the primary's offline bootstrap seed while every later segment is still archived, and
  only otherwise from a **locked copy of the live primary** (`replication.allowLiveSeedFromPrimary`,
  on by default; `false` never locks the primary, and a new replica then waits for a ready
  replica or a fresh offline seed). A locked copy of a primary under load holds some
  transactions as uncommitted although their commit is already journaled
  ([ISSUES.md](ISSUES.md), issue 2, confirmed): the new replica's control file lists every
  transaction open in the copy from its first archived segment, so they are replayed, and a
  transaction whose start is no longer archived fails the seed rather than being replayed
  partially.
- **The Rust agent.** Every instance pod and every Job that needs it runs `fb-agent`, a static
  binary of the operator image that an init container copies into the pod (since v0.170.0 on
  every cluster; it was opt-in, with the annotation `firebird.cloudnative-firebird.io/agent:
  rust`, from v0.154.0 to v0.169.0, and the annotation is now accepted and ignored). It
  replaced the Perl scripts and the operator's Node sidecars:
  - the segment server (`segment-server`, and `backup-files` without replication): the journal
    requests, the database's state from one attachment that stays open (2 ms instead of 70 ms),
    the backup files, the seed copies, fences, nbackup, the switches of synchronous replication,
    the in-place promotion, the pruning of the archive, the recovery-point sampler and the
    primary's isolation check. Where the Firebird server refuses its own attachments it asks
    the image's `isql`, `fbsvcmgr` and `gfix`;
  - the segment puller, which waits on the primary for the next segment (WAIT): an archived
    segment reaches a replica in about 0.1 s instead of 2.5 s with a 5 s poll;
  - the replication init container's helpers (seed fetch, replica control file, the header's
    replication sequence); the init container itself stays a shell script around Firebird's
    tools;
  - with `segmentTLS`, TLS in the agent itself: the segment server, the puller, the replication
    init and the Jobs' programs (since v0.171.0 without a proxy sidecar, which took 2 MB of
    memory as the agent's and 64 MB as the Node process before it);
  - the primary Lease holder sidecar (about 2 MB instead of about 100 MB);
  - the custom metrics exporter (`monitoring.customQueriesConfigMap`);
  - the Jobs' programs: switchover, failover, synchronous standby, backup files, the journal
    archive, point-in-time recovery.

  The plan and the measurements are in [docs/rust-agent-roadmap.md](docs/rust-agent-roadmap.md)
  and [docs/rust-agent-segment-server.md](docs/rust-agent-segment-server.md). Upgrading to
  v0.170.0 restarts the instances of every cluster, primary last. On a cluster that did not run
  the agent, until an instance has restarted, a container of it that restarts on its own (a
  crash, an OOM kill) finds no Perl script to run and fails until the rolling update reaches
  it. Clusters that ran it keep the init script under its former name until v0.172.0, which
  drops it: upgrading from v0.169.0 or earlier straight to v0.172.0 or later, a pod that opted
  in and re-runs its init container in place (a node restart) before the rolling update
  replaces it fails the same way until then.
- **Complete segments only** (since v0.155.0, with or without the agent): a journal segment is
  offered to the replicas once its file in the archive is complete. Firebird archives a segment
  with a plain copy; one fetched during that copy would have been too short for the replica,
  which skips such a file, and never fetched again. Since v0.173.0 the archive command copies to
  `<segment>.tmp` and renames it once complete, so the archive never holds a partial segment
  under its name; the agent prunes a copy left unfinished (an instance stopped during it) after
  an hour.
- The seed stays usable: while no replica holds segments back (a single instance), the primary
  keeps the segments after the seed up to `maxSegmentRetentionHours` (7 days by default), so an
  instance added later can be seeded from it. Once they are pruned, the primary's init container
  takes a fresh offline copy the next time the primary starts after a clean stop (a rolling
  update, a restart). After an unclean stop the server goes on writing the journal segment it
  had open, so the refresh waits for the next clean restart. Until then a new replica is seeded
  from a live copy (unless `allowLiveSeedFromPrimary: false`).
- The segment server answers its long requests (a segment, a seed, a backup file, the plan of a
  seed, a promotion, an nbackup) from child processes, so it keeps answering the pullers, the
  operator and the Lease holder meanwhile (since v0.154.0). Seed copies, nbackups and the
  in-place promotion still run one at a time. Before, a seed served by the primary held every
  other request for as long as it was downloaded: with automatic failover, one that took longer
  than `contactTimeoutSeconds` (60 s) had the isolation check shut the primary's database down,
  and its Lease was not renewed meanwhile. On earlier versions, seed new replicas of a large
  database from a ready replica, or raise `contactTimeoutSeconds`.

```yaml
spec:
  instances: 3
  replication:
    enabled: true
    archiveTimeoutSeconds: 10     # ship partially filled segments after 10s
    segmentRetentionHours: 24     # keep archived segments on the primary for 24h
    maxSegmentRetentionHours: 168 # ... and up to 7 days while a replica has not applied them
```

Archived segments are deleted from the primary after `segmentRetentionHours`, except those a
replica has not applied yet: the operator sends the primary's segment server the lowest segment
the replicas applied (`status.replicationStatus.segmentRetention`), and those segments are kept up
to `maxSegmentRetentionHours` (default 168, never below `segmentRetentionHours`). A replica that
is slow or stopped for a while (a node drain, a long maintenance) then catches up from the archive
instead of needing a re-seed. A replica that is not ready keeps its last known position; one that
is scaled away no longer holds segments back. The floor is stored on the primary's volume.

With `pruneAppliedSegments: true` the primary deletes segments as soon as every replica has
applied them (below that floor; the floor segment itself may be partly applied), instead of
keeping them for `segmentRetentionHours`, so the archive is bounded by the replicas' progress.
With `journalArchiveS3`, a segment is also kept until the journal archive Job has uploaded it (it
reports the uploaded segments to the primary after each successful upload). New replicas are then
seeded from a ready replica, since the primary's offline bootstrap seed needs every segment after
it. The retention settings still apply to segments no replica has applied.

**Enabling replication on an existing cluster.** Setting `replication.enabled` on a running
cluster keeps the primary's data. The operator restarts the primary first; its init container
enables publication on the existing database offline and writes the offline bootstrap seed, as
for a database created with replication. The other instances are restarted next. Without
replication each of them had a database of its own, which cannot become a replica: it is kept
aside as `pre-replication-<timestamp>.fdb` in the instance's data directory (never deleted) and
the instance is seeded from the primary. A database that already publishes but has no seed gets
one on its next clean start (see above).

### Replication Lag

With replication, every reconcile (at least every 30 s) the operator asks the primary's segment
server for its archived journal segments and each ready replica's segment server for the segment
it has applied. A replica's lag is the number of archived segments it has not applied and the age
of the oldest of them:

```yaml
status:
  replicationStatus:
    primaryPod: my-cluster-0
    lastArchivedSequence: 1422
    replicas:
      - name: my-cluster-1
        appliedSequence: 1422
        pendingSegments: 0
        lagSegments: 0
        lagSeconds: 0
      - name: my-cluster-2
        appliedSequence: 1417
        pendingSegments: 3
        lagSegments: 5
        lagSeconds: 41
```

The lag is also written to each replica's `firebird.cloudnative-firebird.io/replication-lag-seconds`
annotation, which lag-aware read-only routing (`readOnlyRouting.maxLagSeconds`) uses to take
lagging replicas out of the `-replica` Service. Transactions still in the primary's active segment
are not counted (`archiveTimeoutSeconds` bounds them). With `networkPolicy.enabled`, the generated
policy lets the operator's pods reach the segment port (namespace from `OPERATOR_NAMESPACE`).

### Operator Metrics

The operator serves Prometheus metrics on `/metrics` of its health port (8080, container port
`http`), updated on every reconcile. The replication lag it measures is exported directly, so
alerting on it needs no exporter sidecar:

| Metric | Labels | Meaning |
|--------|--------|---------|
| `firebird_cluster_instances` | `namespace`, `cluster` | `spec.instances` |
| `firebird_cluster_ready_instances` | `namespace`, `cluster` | Instances whose pod is ready |
| `firebird_cluster_fenced_instances` | `namespace`, `cluster` | Fenced instances |
| `firebird_cluster_ready` | `namespace`, `cluster` | 1 when the phase is `Running` |
| `firebird_cluster_segment_tls` | `namespace`, `cluster` | 1 when segment shipping is encrypted (`spec.segmentTLS.enabled`) |
| `firebird_cluster_primary_lease_age_seconds` | `namespace`, `cluster` | Seconds since the primary last renewed its Lease (`failover.primaryLease`; -1 without a renewal time) |
| `firebird_replication_last_archived_sequence` | `namespace`, `cluster` | Last segment archived on the primary |
| `firebird_replication_lag_seconds` | `namespace`, `cluster`, `pod` | Age of the oldest archived segment the replica has not applied |
| `firebird_replication_lag_segments` | `namespace`, `cluster`, `pod` | Archived segments the replica has not applied |
| `firebird_replication_pending_segments` | `namespace`, `cluster`, `pod` | Segments received but not applied yet |
| `firebird_replication_applied_sequence` | `namespace`, `cluster`, `pod` | Segment applied by the replica |
| `firebird_replication_ahead_of_primary` | `namespace`, `cluster`, `pod` | 1 when the replica applied a later segment than the primary last archived: it no longer follows the primary and is re-seeded (`JournalBehindReplicas`, `status.replicationStatus.replicas[].aheadOfPrimary`; v0.148.0) |
| `firebird_replication_ahead_reseeds_total` | `namespace`, `cluster`, `pod` | Re-seeds the operator started for replicas ahead of the primary's journal (counter, v0.148.0) |
| `firebird_replication_diverged` | `namespace`, `cluster`, `pod` | 1 when the replica holds segments of another timeline than the primary's: a lost primary's (`ReplicaDiverged`, `status.replicationStatus.replicas[].diverged`; v0.201.0) |
| `firebird_replication_diverged_reseeds_total` | `namespace`, `cluster`, `pod` | Re-seeds the operator started for replicas whose segments diverged from the primary's timeline (counter, v0.201.0) |
| `firebird_promotions_total` | `namespace`, `cluster`, `kind`, `mode` | Promotions of a new primary by `kind` (`switchover`, `failover`) and `mode` (`in_place`, or `offline`: the target restarted to be promoted) (counter, v0.149.0) |
| `firebird_promotion_header_retries_total` | `namespace`, `cluster` | Header rounds in-place promotions repeated because the server went online without the replication sequence written (counter, `PromotionHeaderRetried` warnings; ISSUES.md issue 10; v0.149.0) |
| `firebird_operator_reconciles_total` | `namespace`, `cluster`, `result` | Reconciles by result (`success`, `error`) |
| `firebird_cluster_phase` | `namespace`, `cluster`, `phase` | 1 for the cluster's current phase (one series: `Running`, `Hibernated`, `Paused`, `Degraded` and the others), v0.174.0 |
| `firebird_backup_last_success_timestamp_seconds` | `namespace`, `cluster` | When the cluster's last successful backup completed (Unix seconds), from the backups' status, v0.174.0 |
| `firebird_backup_last_failure_timestamp_seconds` | `namespace`, `cluster` | When the cluster's last failed backup started (or was created), v0.174.0 |
| `firebird_restore_drill_last_outcome` | `namespace`, `scheduled_backup`, `cluster` | 1 when the schedule's last restore drill restored and validated its backup, 0 when not, v0.199.0 |
| `firebird_restore_drill_last_success_timestamp_seconds` | `namespace`, `scheduled_backup`, `cluster` | When the schedule's last successful restore drill ended (Unix seconds), v0.199.0 |

A replica that cannot be measured has no lag series (alert on `absent()` or on
`firebird_cluster_ready_instances`); the series of a deleted cluster are dropped.
`config/deploy/podmonitor.yaml` scrapes the operator with the Prometheus Operator, and the
generated Grafana dashboard has ready-instance and replication-lag panels, and since v0.150.0 one
for replicas ahead of the primary's journal (and their re-seeds) and one for promotions by kind and
mode with the repeated header rounds.

#### Alerting rules

Since v0.174.0 the operator ships alerting rules on these metrics:
[config/monitoring/firebird.rules.yaml](config/monitoring/firebird.rules.yaml), a Prometheus rule
file. Load it into Prometheus as it is, apply `config/deploy/prometheusrule.yaml` (the same groups as
a `PrometheusRule`) with the Prometheus Operator, or set the chart's `prometheusRule.enabled`
(`prometheusRule.labels` for your Prometheus' `ruleSelector`); scrape the operator first
(`podMonitor.enabled`). The thresholds are starting points: copy the file and adjust them.

| Alert | Severity | When |
|---|---|---|
| `FirebirdOperatorDown` | critical | no operator pod scraped for 5 minutes |
| `FirebirdOperatorNoLeader` | critical | no operator replica holds the leader Lease for 5 minutes |
| `FirebirdReconcileErrors` | warning | more than half of a cluster's reconciles fail for 15 minutes |
| `FirebirdClusterDegraded` | warning | the cluster is `Degraded` for 10 minutes |
| `FirebirdClusterNotRunning` | warning | not `Running` for 30 minutes (hibernated and paused clusters aside) |
| `FirebirdInstancesNotReady` | warning | fewer ready instances than `spec.instances` for 15 minutes (hibernated and paused aside) |
| `FirebirdInstancesFenced` | info | fenced instances for an hour |
| `FirebirdSegmentTlsOff` | info | segments shipped in plain text (`segmentTLS.enabled: false`) for an hour |
| `FirebirdReplicaLagging` | warning | a replica more than 5 minutes behind for 10 minutes |
| `FirebirdReplicaLaggingCritical` | critical | a replica more than 30 minutes behind for 10 minutes |
| `FirebirdReplicaAheadOfPrimary` | warning | a replica no longer following the primary's journal for 10 minutes |
| `FirebirdReplicasReseededAheadOfPrimary` | warning | more than two such re-seeds a day (ISSUES.md issue 10) |
| `FirebirdPrimaryLeaseStale` | critical | the primary Lease not renewed for over a minute, for 2 minutes |
| `FirebirdFailover` | warning | a failover in the last 10 minutes |
| `FirebirdPromotionsOffline` | info | an in-place promotion fell back to a restart of its target in the last day |
| `FirebirdPromotionHeaderRetried` | info | a promotion wrote its header again in the last week |
| `FirebirdBackupFailed` | warning | the cluster's last backup failed (later than its last success, or none succeeded) |
| `FirebirdBackupTooOld` | warning | no backup of the cluster succeeded in 26 hours (for clusters backed up daily) |

The backup alerts use the times of each cluster's last successful and last failed backup, which
the operator takes from the backups' status (so they are back after an operator restart); a
cluster that was never backed up has neither. `promtool test rules` checks the rules in the CI
(`config/monitoring/firebird.rules.test.yaml`).

### Custom Metrics Queries

`monitoring.customQueriesConfigMap` and `monitoring.customQueriesSecret` (CloudNativePG's fields
and query format, since v0.112.0) list ConfigMap and Secret keys holding SQL queries as YAML. Every
instance then runs a `metrics-exporter` sidecar (the Firebird image, `isql` against the local
server, or the agent's own attachment, see below) serving them on port 9187 (`custom-metrics`, `/metrics`):

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: firebird-queries
data:
  queries.yaml: |
    attachments:
      query: "SELECT TRIM(MON$USER) AS USERNAME, COUNT(*) AS TOTAL FROM MON$ATTACHMENTS GROUP BY 1"
      metrics:
        - username: { usage: LABEL, description: "User" }
        - total: { usage: GAUGE, description: "Attachments per user" }
    database:
      query: "SELECT MON$NEXT_TRANSACTION AS NEXT_TRANSACTION FROM MON$DATABASE"
      primary: true
      metrics:
        - next_transaction: { usage: COUNTER, description: "Next transaction" }
---
# in the FirebirdCluster
spec:
  monitoring:
    enablePodMonitor: true
    customQueriesConfigMap:
      - { name: firebird-queries, key: queries.yaml }
```

gives `firebird_attachments_total{username="SYSDBA"} 2` and `firebird_database_next_transaction`.
Each column is a `GAUGE`, `COUNTER`, `LABEL` (a label of the row's metrics) or `DISCARD`. Queries
with `primary: true` run only where the database is not a replica. A query of the same name in a
later source replaces an earlier one (Secrets after ConfigMaps). The operator re-reads the sources
on every reconcile and renders them into the `<cluster>-custom-queries` Secret, which the sidecar
reads on each scrape: changed queries apply within a minute or two, without restarting anything.
A missing source or an invalid query is left out and reported with a `CustomQueriesInvalid`
event. Besides the queries' metrics, the sidecar serves `firebird_up` and, per query,
`firebird_exporter_query_error` and `firebird_exporter_query_duration_seconds`; a failing query's
error is in the sidecar's log. With `enablePodMonitor`, the PodMonitor scrapes the `custom-metrics`
port.

**Over the agent's own attachment (since v0.186.0).** By default the sidecar starts one `isql`
per query on every scrape and serves the values as `isql` prints them. With
`monitoring.customQueriesClient: agent` it runs them over the agent's own Firebird client
instead: one attachment for the whole scrape, each statement in its own read-only read-committed
transaction, and no process started. The values are typed, so some of them change form:

| Value | `isql` (default) | `agent` |
|---|---|---|
| `INTEGER`, `BIGINT`, `NUMERIC(9,2)` | `3`, `12.50` | the same |
| `DOUBLE PRECISION` | `0.2500000000000000` | `0.25` |
| `BOOLEAN` | `<true>`: no sample | `1` or `0` |
| `DATE`, `TIMESTAMP` (with or without time zone) | `1970-01-02 00:00:00.0000`: no sample | seconds since the Unix epoch, UTC (`86400`) |
| `TIME` | `10:00:00.0000`: no sample | seconds since midnight |
| text `BLOB` as a label | the blob id | its text |
| `NULL` | `<null>`: no label, no sample | the same |

A query still has `QUERY_TIMEOUT_SECONDS` (10 s); one that takes longer is reported as failed and
the next query gets a new attachment. Changing the option rolls the instances (the sidecar's
environment); `isql` stays the default. The CI compares both clients against Firebird 4, 5 and the
6 snapshot (`hack/agent/metrics.sh`, which also prints the time per scrape of each): a scrape of
three queries took 293 ms with `isql` and 15 ms with the agent's attachment on Firebird 4 and 5.

### Planned Switchover

Promote a replica with the `targetPrimary` annotation (CloudNativePG's `kubectl cnpg promote`):

```bash
kubectl annotate firebirdcluster my-cluster firebird.cloudnative-firebird.io/targetPrimary=my-cluster-1 --overwrite
kubectl get firebirdcluster my-cluster -o jsonpath='{.status.switchover}'
```

1. **Stopping**: the primary leaves the primary Service (its role label becomes `stopping`, so new
   clients are refused while open connections stay; it is `primary` again if the switchover
   fails). A Job puts the primary's database into full shutdown (no more writes; clients are
   disconnected), reads its last replication sequence *S*, and waits until segment *S* is archived
   and every ready replica, the target included, has applied it (the segment servers report each
   replica's control file position with a `POSITION` query). It then promotes the target **in
   place**, without restarting it (its segment server's `PROMOTE`). This takes a full shutdown of
   about a second, during which:
   - the target's header gets replication sequence *S*, so its journal continues at *S + 1* and
     the other replicas keep applying without re-seeding;
   - it gets a fresh offline bootstrap seed;
   - it is brought back online with replica mode none and publication.
2. **Promoting**: the operator moves the leader Lease, the `primary` ConfigMap entry and the
   routing label to the target, and restarts the old primary. Its init container makes it a
   read-only replica positioned after *S*. Replicas that were not ready are re-seeded.
   `status.switchover.promotedInPlace` says the target kept running.
3. **Completed** once the target is ready and the old primary is ready as a new pod.

Writes are unavailable from the start of step 1 until the target is promoted, about the Job's
run time, without pod restarts. By default the primary's clients are disconnected at once (their
open transactions are rolled back). `spec.switchoverDelay` (seconds, CloudNativePG's
`switchoverDelay`, since v0.114.0) gives them that long to finish first: the Job polls the
primary's remote client attachments (`MON$ATTACHMENTS`, every 2 s, as the smart shutdown does; the
operator's sidecars do not count) and stops writes as soon as none is attached, or after the
delay, when the clients still attached are disconnected. New clients are refused meanwhile, as by
CloudNativePG's smart shutdown: the primary has left the primary Service (since v0.117.0), while
the connections already open stay until they end or the delay passes (Firebird's own shutdown
timeouts do not wait for idle clients, so the Job waits itself). A client connecting to the primary
pod by name, past the Service, is still admitted. The same applies to the switchovers a rolling update makes with
`primaryUpdateMethod: switchover`. `status.switchover.message` and the Job's log say how long the
clients have; automatic failover does not start while the switchover is in progress. The promotion's short full shutdown of the target's database is
tried up to five times, three seconds apart, as a busy server can refuse it (since v0.110.0; the
operator's event carries the server's messages if every attempt fails). If the in-place promotion
fails, the target stays a replica:
the operator then restarts it, and its init container promotes it offline in the same way,
which is slower (a pod restart). If the Job fails (for example a replica does not catch up
within five minutes) the old primary is brought back online and stays primary, unless the target
reports that it was already promoted; change the annotation to retry.

A target promoted in place keeps the role until its next restart even if the ConfigMap has not
reached its files yet (a `promoted` marker in its replication directory, removed by the init
container). A restart that finds the promote directive applies nothing twice.

Since v0.147.0 the in-place promotion writes the header only once the server has closed the
database after the full shutdown. It waits for the exclusive lock a SuperServer holds on an open
database file, up to `PROMOTE_CLOSE_TIMEOUT_SECONDS` (30). Once the database is online it reads the
sequence back, and repeats the round up to `PROMOTE_HEADER_ATTEMPTS` (3) if the server went online
without it, before leaving the replica to the offline promotion ([ISSUES.md](ISSUES.md) issue 10). Both promotions also record the segment the new primary's journal continues after (a
`journal-floor` file in its replication directory, since v0.144.0). Once its database is online
again, the in-place promotion checks that the server journals after that segment, and fails over to
the offline promotion otherwise. At the next restart the init container raises a database header
that fell behind the floor, while no server has the database open. A Firebird 6 snapshot once
restarted the journal of a primary promoted in place at segment 1 instead of 63 after a restart, and
the replicas, at 62, skipped every new segment as already applied ([ISSUES.md](ISSUES.md)
issue 10). The floor is removed once the
header has reached it. The operator records a `JournalBehindReplicas` warning when a replica has
applied a later segment than the primary last archived. Such replicas no longer follow the primary,
and since v0.145.0 the operator re-seeds them as the reseed annotation does. It first lists the
archive again after measuring the replicas, so a segment archived and applied in between is not
taken for one.

**Timelines** (since v0.201.0). A position alone cannot tell a replica that applied a lost primary's
segments apart from one that follows the new primary, once the new primary has journaled as far: a
replica that fetched the old primary's segment 41 before a failover that promoted a replica at 40
skips the new primary's segment 41 as applied already and goes on from there on diverged data.
So every promotion starts a timeline, as PostgreSQL's do. The replication directory holds the
history in a `timeline` file, one `<id> <branch>` line per timeline (`<pod>-<epoch> <segment>`). The
first primary starts it at segment 0, and each promotion, in place or offline, appends its own line
after the last segment the promoted replica had, before its journal writes a segment. Each
declarative database keeps a history of its own. Before it fetches anything, a replica's puller asks
the primary for its history (`TIMELINE`). It checks which timeline the last segment it holds is on
(fetched or applied, whichever is later): in its own history and in the primary's. The same one:
it follows the primary and takes the primary's history as its own. Another one: it stops fetching
and records what it found (`diverged`, which the segment server answers as `DIVERGED`). The
operator asks every replica it measures. It records a `ReplicaDiverged` warning and
`status.replicationStatus.replicas[].diverged` (`databases[].diverged` for a declarative
database), and re-seeds the replica as the reseed annotation does. A seed drops the old history,
and the replica takes the primary's again. A synchronous standby takes the primary's history without
the check: it is attached to that primary. Where a side cannot tell, the replica goes on as
before: a primary without `TIMELINE` (an earlier agent), a replica without a history yet (one
from before v0.201.0, or just seeded), or a segment before a history's first branch (a replica
promoted before it had one). A replica cluster's archive follower is not checked.

### Automatic Failover

Opt in per cluster (replication is experimental):

```yaml
spec:
  replication:
    enabled: true
    failover:
      enabled: true
      delaySeconds: 30     # how long the primary may be unavailable (not ready) first
```

When the primary pod has not been ready for `delaySeconds` (`status.primaryNotReadySince`), the
operator runs an election Job: every ready replica gets up to a minute to apply the segments it
already received, then reports its position (`POSITION`), and the most advanced one wins. The
election changes nothing, so if the primary recovers meanwhile it is simply discarded.

Once the operator commits to the failover:
- The Lease and the `targetPrimary` annotation move to the winner.
- A promote Job then promotes the winner **in place**, like a planned switchover: no restart, and
  its journal continues after the last segment it applied, or after the journal archive's last
  segment if that is higher. `status.switchover.promotedInPlace` records it.
- If that fails, the winner is restarted and promoted offline instead.
- Replicas behind the winner are re-seeded.
- The old primary is **re-seeded** when it comes back (restarted if its pod is still there),
  because it may have committed transactions that never reached a replica.

- Replication is asynchronous: transactions the replicas had not received when the primary
  failed are lost. `archiveTimeoutSeconds` bounds how long a committed transaction can wait on
  the primary before being shipped.
- A fenced primary is never failed over, and there is no failover without a ready replica.
- **Every instance deleted at once** (v0.195.0, CloudNativePG #11940), e.g. by
  `kubectl delete pod -l ...`: while every instance pod was recreated together with the primary's
  (within 60 seconds of it) and the primary has had less than the restart grace period (300
  seconds, or `delaySeconds` if longer) to start, it is not failed over, so the replica that
  happens to be ready first does not replace it and cost it what it had not shipped. A
  `FailoverCancelled` event says so when a countdown had begun. A primary recreated alone (its
  node lost) is failed over as usual.
- A cluster of several instances replicating asynchronously gets a webhook warning saying so on
  creation, and when `instances` or `replication` change (v0.195.0, CloudNativePG #11148).
- `status.switchover` reports the failover (`kind: failover`, phases `Electing`, `Promoting`,
  `Completed` or `Failed`).
- **Isolation check** (CloudNativePG's `isolationCheck`, on by default with failover): the
  primary's replication sidecar checks every 5 seconds whether it can reach the Kubernetes API
  server or the segment server of any other instance (through the headless Service). When it has
  reached neither for `timeoutSeconds`, it puts its database into full shutdown, like a fenced
  instance: clients cut off with it (e.g. on a partitioned node) cannot keep writing to a primary
  that a failover replaces on the other side. The failover delay is raised to at least
  `timeoutSeconds + 10`, so the old primary has fenced itself before a replica is promoted. If
  the operator reaches it again while it still holds the Lease (no failover happened), it brings
  the database back online (`PrimaryRejoined` event); otherwise it is re-seeded as above.

```yaml
    failover:
      enabled: true
      isolationCheck:
        enabled: true        # default
        timeoutSeconds: 20   # default, 5 to 3600
        fenceWhenUnreached: true   # default
        contactTimeoutSeconds: 60  # default, 45 to 3600
```

- **A primary nothing reaches** (`fenceWhenUnreached`, since v0.74.0): reaching the API server
  is not enough. The segment server records every authenticated request it answers (the
  operator's checks at least every reconcile, the replicas' pullers every 5 seconds). When
  neither the operator nor any replica has reached the primary for `contactTimeoutSeconds`, and
  the headless Service lists other instances, the primary fences itself the same way, although
  it still reaches the API server. That is a primary cut off on the other side of a partition
  (below): it stops taking writes before the operator promotes a replica, which waits
  `contactTimeoutSeconds - 15` (45 seconds by default) for a cut-off primary instead of
  `delaySeconds` when that is longer. The price: if the operator (every replica of it) and every
  instance stop reaching the primary for that long at the same time, it stops taking writes until
  the operator reaches it again and brings it back online. `fenceWhenUnreached: false` turns
  this off.

  The other instances are found through cluster DNS, which can be lost in the same partition
  (since v0.78.0). The primary looks them up on every check, with a 2-second limit, and keeps
  the addresses of the last answer on its volume. When DNS does not answer, it goes by those
  addresses together with the instances' current addresses, which the operator publishes in the
  cluster ConfigMap (`peer-addresses`, since v0.80.0), or by its list of ready replicas when it
  knows no address at all. It then fences itself only when none of the known addresses answers either. A DNS outage
  alone, in which it still reaches the other instances, does not fence it: the operator and the
  replicas cannot resolve it then either, and nothing fails it over.

- **Cut-off primary**: a primary whose pod stays ready (the kubelet still sees it) but that the
  rest of the cluster has lost is failed over too. Each replica's segment puller records when it
  last reached the primary's segment server (`PRIMARYSEEN`); the primary counts as unavailable
  when the operator cannot reach its segment server either and every ready replica it reaches
  has not reached the primary for 30 seconds or more (at least one must answer). The
  `PrimaryNotReady` event then says `ready but cut off`, and the failover proceeds as above
  after `delaySeconds`; it deletes the old primary's pod, which comes back as a replica and is
  re-seeded, so clients connected to it on its side of the partition stop writing to it.

Before v0.74.0, a primary that still reached the API server was not fenced, so clients that
still reached it could keep writing to it until the failover deleted its pod (writes then
discarded by the re-seed). It now fences itself first (above), unless `fenceWhenUnreached` is
off. The fence needs the cluster DNS (the headless Service) to know that replicas exist.

#### Primary Lease (promotion mutex)

CloudNativePG 1.30 makes the primary hold a Lease and promotes only once it is free. Since
v0.87.0 this is the default for **new** clusters with automatic failover on Kubernetes 1.29 or
later (native sidecars): the operator records the decision in the
`firebird.cloudnative-firebird.io/primary-lease` annotation on a cluster's first reconcile
(`enabled`, or `pinned` for clusters that already had a StatefulSet when the operator first saw
them, since the sidecar would restart their instances), with a `PrimaryLeaseDefaulted` event, so
it never changes for an existing cluster; `PRIMARY_LEASE_DEFAULT` on the operator (`auto`,
`true`, `false`) sets it for clusters created from then on. The owner's choice always wins
(v0.86.0):

```yaml
    failover:
      enabled: true
      primaryLease:
        enabled: true         # or false; unset: as recorded on the cluster
        durationSeconds: 15   # default; 5 to 120
```

Without it the cluster Lease (`<cluster>-lease`) only records which instance is the primary: the
operator moves it when it promotes, and nothing renews it. A cluster recreated under the name of
one deleted with orphan propagation (or restored by a backup tool) finds that Lease without its
owner: since v0.134.0 the operator adopts it, keeping its holder, the instance whose volume held
the primary, and records a `LeaseAdopted` event. Since v0.142.0 it first adopts the other objects
the deleted cluster made and left: the StatefulSet, Services, ConfigMaps, Secrets,
PodDisruptionBudget, NetworkPolicy, CronJobs, Role and RoleBinding that carry its
`app.kubernetes.io/managed-by: cloudnative-firebird-operator` and cluster labels and no other
controller (a `ResourcesAdopted` event lists them). Deleting the recreated cluster then deletes
them too. The volumes keep no owner, as always, so deleting a cluster never deletes its data.
A segment TLS Secret or peers ConfigMap made before v0.142.0 lacks the `managed-by` label and is
adopted once the operator next writes it. Since v0.143.0 a cluster being deleted is not reconciled, the
operator's updates never set an owner (since v0.146.0 not even one the object had when it was
read), a reconcile of a cluster the watch saw deleted or replaced creates nothing (v0.146.0), and
the adoption first checks that the cluster still exists under the same uid: a reconcile that started from the deleted
cluster's copy would give everything back to it, and the garbage collector would then remove the
StatefulSet (restarting the instances) and the rest. With it a `lease-holder` sidecar (`fb-agent
lease-holder`, from the operator image) in every instance pod renews the Lease every
third of `durationSeconds` while its pod is the primary and its database is online, through the
pod's ServiceAccount (a Role on that one Lease and a RoleBinding the operator manages, and a
token projected into the sidecar alone):

- the primary **fences** its database (the isolation check's full shutdown) when the Lease names
  another instance (the operator promoted a replica) or when it could not renew the Lease for
  the **renew deadline**, two thirds of `durationSeconds` (10 of the default 15 s, as
  CloudNativePG's `renewDeadline`). It cannot reach the API server, and the operator may promote
  a replica on the other side once the Lease expires. The deadline counts from when the last
  successful renewal was sent, and a check every second enforces it even while a renewal is still
  waiting on the API server, so the fence lands about a third of the duration before the Lease can
  expire (before v0.137.0 it came once the whole duration had passed, at the expiry). Clients that
  still reach it cannot write to a database that may no longer be the primary. The sidecar brings it back online itself once it can re-acquire the Lease (the
  Lease still names it, or nobody: with the version it read, so a failover that took the Lease
  over meanwhile wins). A fence by the isolation check (nothing reached the primary) stays the
  operator's to lift, as before: a primary that still reaches the API server but nothing else
  must not take writes again on its own. A primary replaced meanwhile is re-seeded;
- a primary whose database is down stops renewing, so the Lease expires on its own;
- the operator **promotes a replica only once the Lease has expired**: a primary that still
  renews it is alive, online and reaching the API server, and is never replaced. A failover that
  has elected its target waits (`status.switchover.message`, a `PrimaryLeaseHeld` event) until
  then, and takes the Lease over with the version it read: a renewal by the old primary that
  lands first wins, and the failover looks again. A planned switchover stops the primary first,
  as before.

**Moving pinned clusters** (v0.88.0): `PRIMARY_LEASE_MIGRATE=pinned` on the operator moves the
clusters it pinned at the upgrade (annotation `pinned`) over to the primary Lease itself, one
cluster at a time and only when the cluster is idle (running, every instance ready, no rolling
update, switchover or fencing), as `SEGMENT_TLS_MIGRATE` does for segment TLS. The annotation
becomes `in-progress`; a cluster with automatic failover then restarts its instances one by one
(the primary last) to add the sidecar, a cluster without changes nothing now and holds its Lease
once failover is enabled; once every instance runs what it needs the annotation becomes `done`.
Events: `PrimaryLeaseMigrationStarted`, `PrimaryLeaseMigrated`, `PrimaryLeaseMigrationSkipped`
(the owner set `failover.primaryLease.enabled` meanwhile; `skip` by hand keeps a cluster out).

`firebird_cluster_primary_lease_age_seconds` shows how long ago the primary renewed the Lease.
Enabling it on a cluster that runs restarts the instances (a rolling update, the primary last) to
add the sidecar, as enabling failover does for the isolation check; the kind CI checks the
default on new clusters, then cuts a primary off from the API server alone and checks that it
fences itself before the operator fails over.

**A hung local server** (v0.136.0): the segment server and the isolation check reach their
instance's Firebird server through `isql`, `fbsvcmgr` and `gfix` on `localhost`, and each call
now runs under `timeout` (TERM at the limit, KILL 5 s later), as the metrics exporter's queries
do. Before, one call to a server that accepted the connection and never answered held the
segment server, and every request waiting behind it, until the server came back. Reads, such as
the state the Lease holder asks for and the operator's `MON$DATABASE` values, give up after
`LOCAL_QUERY_TIMEOUT_SECONDS` (10 s, the time the Lease holder waits for STATE). Changes give up
after `LOCAL_COMMAND_TIMEOUT_SECONDS` (60 s): the full shutdown of a fence, bringing the database
online, the replica mode, the backup lock of a seed copy, and publication. A call that times out
fails like any refused call, so a fence is retried and a promotion falls back to the offline one.
The sidecar's log says which command timed out. The `nbackup` the segment server takes (backups
from a replica) and its file copies scale with the database and have no limit
(CloudNativePG #11718).

### Synchronous Replication

```yaml
spec:
  instances: 3
  replication:
    enabled: true
    mode: sync
    synchronous:
      dataDurability: required      # default; or preferred
      standbyUnavailableSeconds: 30 # preferred, or replaceUnavailable
      replaceUnavailable: false     # replace a standby down that long by another replica
      failoverQuorum: false         # hold a failover while no attached standby is ready
      detachForUpdates: false       # required only: see Rolling updates below
      number: 1                     # synchronous standbys (default 1, at most instances - 1)
      nodeFailureDomainKeys:        # standbys outside the primary's zone when possible
        - topology.kubernetes.io/zone
      rebalance:                    # optional: move standbys out of the primary's zone later
        schedule: "0 3 * * *"       # windows' starts (UTC)
        windowMinutes: 60
```

With `mode: sync` one replica, the **synchronous standby**, receives every change from the
primary directly (Firebird's `sync_replica`): a commit completes only once the standby applied it,
so the standby never misses a committed transaction. The other replicas stay asynchronous.
`status.synchronous` shows the last attach or detach and its state (`Attaching`, `Attached`,
`Detaching`, `Detached`, `Failed`) and `standbys`, every attached standby, with `SyncStandby*`
events.

**Several standbys** (`synchronous.number`, CloudNativePG's `number`): the primary lists every
attached standby as a `sync_replica`, and Firebird applies each commit on all of them before it
completes (verified: with one of two standbys down, commits fail and are applied on neither). So
`number: 2` means two standbys that each have every committed transaction; there is no "any one
of them" quorum. They are attached and detached one at a time; each one's unavailability counts
on its own (`preferred` detaches only the one that is down, `required` blocks writes until it is
back), and lowering `number` detaches the highest ordinal. A failover promotes the lowest-ordinal
ready standby. Rolling updates restart the other replicas first, then the standbys from the
highest ordinal down, each handed over as below.

**Standbys in another failure domain** (since v0.198.0, CloudNativePG 1.31's
`podFailureDomainKeys` and `nodeFailureDomainKeys`). With `nodeFailureDomainKeys` (labels of the
nodes, e.g. `topology.kubernetes.io/zone`) or `podFailureDomainKeys` (labels of the instance pods),
at most one of them, the values of the keys make an instance's failure domain. A standby is chosen
outside the primary's failure domain when a ready, caught-up replica there can be attached, the
lowest ordinal first; otherwise the usual choice applies, so a cluster in one zone still gets a
standby. An instance missing one of the labels, or whose node the operator cannot read, has no
failure domain: it is not taken for another one, and a primary without one gets the usual choice.
`status.synchronous.message` says why, e.g. `attaching db-2 as a synchronous standby (failure domain
eu-west-1b; the primary's eu-west-1a)` or `(no ready replica outside the primary's failure domain
eu-west-1a)`. The choice is made when a standby is attached (a new one, a handover for a rolling
update, after a switchover or failover); by default an attached standby is not moved to another
zone later, as each change of the standbys pauses writes for a moment. Spread the instances over the zones too
(`topologySpreadConstraints`, or `podAntiAffinity` with `topologyKey: topology.kubernetes.io/zone`),
so that one is there to choose. The operator reads nodes for this (`get` on `nodes`, in its
ClusterRole since v0.198.0).

**Rebalancing** (since v0.200.0). A standby can end up in the primary's zone: no replica was ready
elsewhere when it was attached, or a switchover moved the primary next to it. `synchronous.rebalance`
moves it in windows of your choosing: a window opens at each time of `schedule` (cron, UTC) and lasts
`windowMinutes` (default 60). In a window, an attached standby in the primary's failure domain, or
in none, is replaced by the replica that would be chosen now when that one is in another failure
domain: the replacement is attached first, then the old standby detached (`detaching db-1: replaced
by db-2 in failure domain eu-west-1b (synchronous.rebalance)`), so every commit stays synchronous
throughout and writes pause twice, once per change. One standby is moved at a time (the highest
ordinal first); `status.synchronous.rebalance` names the move under way, which completes even when
the window closes. Nothing moves during a rolling update, a switchover or failover, or for a minute
after a failed attach. It needs `podFailureDomainKeys` or `nodeFailureDomainKeys` (CRD rule and
webhook).

**Replacing an unavailable standby** (since v0.202.0, `synchronous.replaceUnavailable`). This is
the nearest Firebird comes to CloudNativePG's "any N of M" quorum (`method: any`). A real quorum, a
commit that completes once any N of the M standbys applied it, is not possible: Firebird sends each
change to every `sync_replica` in turn and fails the commit when one of them fails
(`Manager::flush` in `src/jrd/replication/Manager.cpp`, the same in Firebird 5, 6 and `master`), and
nothing in `replication.conf` changes that. With `replaceUnavailable: true` the operator keeps
`number` standbys (the N) from all the other replicas (the M) instead: a standby that has not been
ready for `standbyUnavailableSeconds` (default 30) is replaced by the replica that would be chosen
now (ready, caught up, outside the primary's failure domain first) in one sync-standby Job, a single
write pause: the replacement applies the primary's last segment, the old standby's control file is
moved to that segment (it continues from the journal once back, or is re-seeded if it cannot be
reached), and the primary's `sync_replica` list swaps the one for the other. Commits stay
synchronous on `number` standbys throughout; the difference from a quorum is the wait before the
replacement, during which commits fail as in `required` mode. `status.synchronous.replacing` names
the standby being replaced, with the `SyncStandbyReplacing` and `SyncStandbyReplaced` events
(`db-3 replaced db-1 as a synchronous standby of db-0; db-1 continues from the journal (writes
paused 2s)`). A failover meanwhile does not promote the standby being replaced. With no replica to
take its place, `required` keeps waiting and `preferred` detaches it, as without the setting. A
standby to be detached for another reason (fencing, re-seed, scale-down, a switchover) is detached
as before. It needs a replica beyond the standbys: at least `number + 2` instances (webhook).

- **Attaching** (a sync-standby Job, as soon as a replica is ready and has caught up, lowest
  ordinal first): the primary is put into full shutdown for a moment, the replica applies the
  primary's last journal segment, stops applying the journal (it would otherwise apply every
  change twice), and the primary's segment server writes the `sync_replica` entry to the file
  `replication.conf` includes; Firebird reads it when the database is opened again. Writes pause
  for these few seconds and clients are disconnected, as at the start of a switchover.
  `status.synchronous.message` and the `SyncStandbyAttached` event say how long (`writes paused
  3s`, v0.85.0).
- **Why writes pause**: Firebird reads `replication.conf` (with the included file) only when the
  database is opened, at its first attachment after the last one closed, and has nothing to
  reload it (verified on Firebird 5 and the 6 snapshot; [ISSUES.md](ISSUES.md) issue 9,
  `hack/repro/sync-replica.sh`). With clients attached only a shutdown creates that moment. It
  is also the point where the journal and the synchronous stream agree, so a standby switches
  between them without missing or repeating a change. The pause is the attach itself, not a
  wait: the standby is attached only once it has caught up.
- **Commits**: Firebird applies each transaction on the standby before the commit returns.
  `replication.conf` sets `report_errors = true` and `disable_on_error = false`, so when the
  standby cannot be reached the write fails on the primary (`Replication error`) and is not
  committed; once the standby is back, writes succeed again on their own.
- **dataDurability**: `required` keeps it that way while the standby is down (no write commits
  without it, CloudNativePG's `required`). `preferred` detaches a standby that has not been ready
  for `standbyUnavailableSeconds`; writes then continue asynchronously until a standby is attached
  again. With `replaceUnavailable`, either mode replaces such a standby by another replica instead
  when one is ready (above).
- **Detaching** (a sync-standby Job, again with a short write pause): before a planned switchover
  (the switchover waits for it), a re-seed or fencing of the standby, when it is removed by scaling
  down, when `mode` goes back to `async`, and in `preferred` mode as above. The standby's replica
  control file is moved to the primary's last segment, so it continues from the journal without
  being re-seeded; a standby that cannot be reached is re-seeded. A re-seed request for the
  standby (`reseed` annotation) waits until it is detached.
- **Failover**: an attached, ready standby is promoted without an election, and no committed
  transaction is lost. It is promoted in place like an elected replica; its journal continues
  after the last segment it saw archived on the old primary. The other replicas, which may lack the old primary's unshipped segments,
  are re-seeded from it, like the old primary when it returns. Without a ready standby, the
  election runs as for asynchronous replication, unless `failoverQuorum` holds it (below).
- **Quorum-based failover** (since v0.203.0, `synchronous.failoverQuorum`, CloudNativePG's
  `failoverQuorum`). Only the attached standbys are sure to have every committed transaction: the
  asynchronous replicas apply the journal segment by segment, so the most advanced of them may
  lack the last commits. When the primary fails while no attached standby is ready (down, fenced,
  restarting), the election above would promote such a replica, and the standby, the old primary
  and the other replicas would be re-seeded from it: those commits are lost. With
  `failoverQuorum: true` the failover is held instead: a `FailoverHeld` warning (`primary db-0
  unavailable since ...: failover held until the synchronous standby db-1 is ready, or the primary
  recovers (synchronous.failoverQuorum)`) and `status.failoverHeldSince`, and nothing is promoted
  until a standby is ready again (it is then promoted as above, its message saying the failover
  was held) or the primary recovers (`FailoverReleased`). Writes are unavailable meanwhile: the
  setting trades availability for no lost commit, as with CloudNativePG. To give up the wait and
  elect a replica anyway, set `failoverQuorum: false`; the held failover then runs at once. It
  applies only while a standby is attached: with `preferred`, a standby already detached for being
  unavailable no longer holds a failover (commits since then were asynchronous). Firebird 4
  attaches no standby, so it never holds there. Default false.
- **Rolling updates** restart nothing while a sync-standby Job runs, and the standby last of the
  replicas, only once it is detached:
  with another updated replica ready and caught up, the standby is handed over to it first
  (detach, then attach the other one; two short write pauses instead of writes waiting through
  the restart); with `preferred` it is detached even without one (writes continue asynchronously
  until it is attached again after its restart). With `required` and no other replica, it is
  restarted attached and writes wait until it is ready again, unless `detachForUpdates: true`:
  then it is detached first as with `preferred`, and commits made during its restart are
  asynchronous (they reach it through the journal once it is back, and it is attached again).
  This gives up `required`'s guarantee for the length of the restart, for planned updates only;
  with two or more replicas the handover keeps it.
- Any other pod restart of the standby blocks writes with `required` until it is ready again. A
  standby whose volume is replaced outside the operator waits in its init container until it is
  detached (annotate it `reseed=true`).
- **Firebird 5 or later.** Firebird 4 commits while a `sync_replica` cannot be reached: it logs
  the error but does not return it to the client (`report_errors` has no effect there), and the
  replica never receives the transaction (verified on 4.0.7, [ISSUES.md](ISSUES.md) issue 8). A
  standby could then be promoted without transactions the primary committed, so on Firebird 4 the
  operator attaches no standby (it asks the primary's segment server for the engine version,
  `VERSION`), detaches any attached one, replicates asynchronously, and says so in
  `status.synchronous` (phase `Failed`) with a `SyncStandbyFailed` warning; automatic failover
  elects the most advanced replica instead.
- Firebird 5 and later read the standby's password from the server's environment
  (`password_env`). Nothing is written to the ConfigMap.

`hack/repro/sync-replica.sh` shows the Firebird behaviour this relies on: strict synchronous
commits, a replica applying the journal as well getting every change twice, and `sync_replica`
read from an included file when the database is opened again.

### Scheduling (v0.90.0)

The instances of a cluster repel each other, as with CloudNativePG: the StatefulSet's pods carry a
pod anti-affinity among the cluster's instance pods (`app.kubernetes.io/component: database`, its
Job pods are not counted), so that each node runs one instance where it can.

```yaml
spec:
  podAntiAffinity:
    enabled: true          # default for clusters created since v0.90.0
    type: preferred        # default: instances share a node when no other fits; "required": they stay pending
    topologyKey: kubernetes.io/hostname   # default; topology.kubernetes.io/zone spreads over zones
  topologySpreadConstraints:              # Kubernetes TopologySpreadConstraint, passed to the instance pods
    - maxSkew: 1
      topologyKey: topology.kubernetes.io/zone
      whenUnsatisfiable: ScheduleAnyway   # a constraint without labelSelector selects the instance pods
  affinity: {}             # your own rules: kept, the anti-affinity term is added to them
  nodeSelector: {}
  tolerations: []
```

The default is recorded in the `pod-anti-affinity` annotation on the cluster's first reconcile
(`enabled`, a `PodAntiAffinityDefaulted` event). Clusters that already have a StatefulSet when the
operator first sees them are pinned without it (`pinned`), since adding it would restart their
instances: set `podAntiAffinity.enabled: true` to add it, through the usual rolling update. With
`type: required`, an instance no node can take stays pending (`Unschedulable`). A rolling update
recreates such a pod from the new template right away instead of waiting for it to become ready,
and a pod of the new template that no node took does not hold back the restart of the others: a
required anti-affinity also binds the instances already running, which keep the old rule until
they restart. A pending instance found unschedulable before another instance pod was recreated is
recreated once as well, so that the scheduler looks at it again at once rather than within its
5-minute retry. So relaxing the rule (or adding nodes) brings the pending instance up.

### Pod Management

The StatefulSet creates and recreates instance pods in parallel (`podManagementPolicy:
Parallel`). With the default `OrderedReady`, a deleted pod is not recreated while a lower ordinal
is not ready: after a failover to a higher ordinal, the promoted replica waited for the failed
primary, which waited to be re-seeded from it. The policy cannot be changed on an existing
StatefulSet, so the operator re-creates StatefulSets made by earlier versions once, orphaning
their pods: the new StatefulSet adopts them with the same template, and nothing restarts.

### Rolling Updates

The StatefulSet uses the `OnDelete` update strategy and the operator rolls the pods itself
(CloudNativePG's approach), so the primary is restarted only once:

1. Outdated replicas are restarted one at a time, highest ordinal first, each as soon as every
   instance is ready again (the operator watches the instance pods). A restarted replica continues from its replication state; nothing is
   re-seeded.
2. The primary is updated last, according to:

```yaml
spec:
  primaryUpdateStrategy: unsupervised   # or supervised
  primaryUpdateMethod: restart          # or switchover
```

- `unsupervised` + `restart` (default): the primary pod is restarted in place. Writes stop until
  it is ready again. Automatic failover leaves a primary restarted this way alone for up to five
  minutes (or `failover.delaySeconds` if longer), so a planned restart does not become a lossy
  failover.
- `unsupervised` + `switchover`: the operator sets the `targetPrimary` annotation to an updated
  replica; the planned switchover (no data loss) demotes the old primary, whose restart updates
  it. Falls back to a restart when no updated replica is ready or the switchover to it failed.
- `supervised`: the replicas are updated and the primary is left alone
  (`status.rollingUpdate.message` says so) until you switch over with the `targetPrimary`
  annotation or delete the primary pod.

Nothing is restarted while a switchover, failover or re-seed is in progress. Fenced instances are
not restarted; they are updated once unfenced. `status.phase` is `Updating` while instances run
an older revision, and `status.rollingUpdate` lists them.

**In place, without a restart:** when the only change between an instance's revision and the new
one is container resources (`spec.resources`, the exporter's resources), the operator resizes the
running pods (Kubernetes in-place pod resize, 1.33 and later) and marks them updated. It does
this for all instances at once, the primary included. No pod restarts, the primary stays where
it is, and a `RollingUpdate` event says `resized in place`. These cases still restart:
- a lower memory limit, since the running server may use more;
- a new memory limit where there was none;
- a change of QoS class;
- a resize the node refuses or doesn't apply within five minutes;
- any other change.

Firebird reads `firebird.conf` only when the server starts, so `config.settings` changes always
restart the instances.

Without replication the instances are independent. The operator restarts them one at a time,
highest ordinal first, each once every instance is ready again (as the StatefulSet controller's
`RollingUpdate` did), with no switchover and no supervision. Resource-only changes are applied in
place as above. Since v0.71.0 the StatefulSets of such clusters switch to `OnDelete` too; the
template does not change, so nothing restarts.

### Scaling (v0.124.0)

`spec.instances` sets the number of instances; the `FirebirdCluster` scale subresource maps it
(with `status.instances` and the pods' label selector in `status.selector`), so `kubectl scale`
and a HorizontalPodAutoscaler or VerticalPodAutoscaler work on it:

```bash
kubectl scale firebirdcluster my-cluster --replicas=3
```

Scaling up adds instances at the next ordinals; with replication each new replica is seeded from a
ready replica or the primary's offline seed (an instance that was removed earlier comes back on
its kept volume and catches up). Scaling down removes the instances with the highest ordinals, as
the StatefulSet does, and keeps their volumes (`firebird-data-<cluster>-<n>`), so scaling up again
reuses them. The primary can be any ordinal after a switchover or failover: a scale-down that would
remove it waits instead of taking it away. The StatefulSet keeps the primary's ordinal running, the
operator requests a planned switchover to the lowest-ordinal ready replica that stays
(`ScaleDownSwitchover` event, `status.phase` `Updating` with the reason under `phaseReason`), and
the cluster shrinks once the switchover completed. Without a ready replica that stays, it waits
and says so. A scale-down also waits for a switchover or failover in progress whose instances it
would remove. The kind CI scales a replicated cluster 3 → 2 → 1 (the primary at ordinal 1
switches over to ordinal 0 first) and back to 3 through an HPA's minimum.

### Re-seeding a Replica

To re-seed a broken or lagging replica (after CloudNativePG's `unrecoverable` annotation),
annotate its pod:

```bash
kubectl annotate pod my-cluster-2 firebird.cloudnative-firebird.io/reseed=true
```

The operator sees the annotation on the pod right away, lists the request in the cluster ConfigMap
and restarts the pod; its replication init container discards the database and the replication state (not the
security database, so users stay) and seeds it again from another ready replica or the primary's
offline seed. The primary is never re-seeded. `status.reseedingInstances` lists requests until the
new pod is ready. The PVC is kept, which is enough when the data is bad but the volume is fine.

When the volume itself is lost or unusable (local storage on a node that is gone, a broken disk),
ask for a new one:

```bash
kubectl annotate pod my-cluster-2 firebird.cloudnative-firebird.io/reseed=volume
```

The operator records the request in `status.recreatingVolumes`, deletes the claim
(`firebird-data-my-cluster-2`) and the pod, and deletes the pod again while the StatefulSet
recreates it against the old, terminating claim (or waits for a claim it only creates with a new
pod). Once a new claim exists, the pod starts on an empty volume and is seeded like a new replica;
its users (`FirebirdUser`) are applied again, since the volume changed. The request ends when the
pod is ready (`VolumeRecreated` event). Only replicas of a replication cluster qualify: the primary
(switch over first) and standalone instances would start with an empty database, so the annotation
is ignored there.

Known issues and open work are tracked in [ISSUES.md](ISSUES.md) and [TODO.md](TODO.md).

### Backups and Restores

Backups and restores run as Jobs that reach the current primary over the network (the leader
Lease holder, as `<pod>.<cluster>-headless`); they never mount an instance volume.

The operator writes a backup's, restore's or schedule's status only over the version it read
(since v0.138.0, as CloudNativePG does; a user's, role's or database's since v0.139.0). A reconcile
that started from an older copy, such as a watch event queued before the last status write, has its
write refused and stops, so it cannot put an older phase or time back or record a `BackupCompleted`
event twice.

| | Where the backup goes | How |
|---|---|---|
| logical (`gbak`), no `s3` | primary's data directory | service manager `action_backup` |
| physical (`nbackup`, level 0-2), no `s3` | primary's data directory | service manager `action_nbak` |
| logical with `s3` | S3 object `<prefix>/<file>` | `gbak` streams to the Job pod, an `aws` CLI container uploads it |
| physical with `s3` | S3 object `<prefix>/<file>` | `action_nbak` into the data directory, copied to the Job pod through the primary's backup file server, removed from the volume, uploaded |

Physical backups are written by the primary's server into its data directory. With `s3`, the Job
copies the file through the primary's backup file server and removes it from the volume whether or
not the copy succeeded, so the volume needs room for one backup at a time. The backup file server
is the replication sidecar (`segment-server`), or on clusters without replication a small sidecar
(`backup-files`, the same script in a files-only mode); it only serves plain `*.nbk` and `*.fbk`
names in the data directory, to the cluster's own pods (NetworkPolicy), for requests signed
with the SYSDBA password. A physical restore from S3 works the other way:
the Job downloads the files (`backupPath` and `incrementalBackupPaths` are object keys), copies
them next to the database (`restore-<name>-<n>.nbk`), restores them with `action_nrest` and
removes them again. Every transfer (backups, retention, restores, the journal archive,
point-in-time recovery, bootstrap and replica clusters' followers) runs the agent's own S3 client,
`fb-agent objects`, in the cluster's image: no client image to pull, the secret's
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (or the pod's identity), the endpoint, region and
encryption of the configuration. It was opt-in as `s3.client: agent` from v0.188.0 and the
default in v0.192.0; the aws CLI (`s3.client: aws`, `s3.clientImage`) was removed in v0.193.0.
The webhook refuses either field on a create or a change, naming each place; a resource stored
with them keeps working on the agent, and its cluster gets an `S3ClientRemoved` Warning event
until they are removed from it (docs/object-stores.md). Server-side backups share the primary's volume, so they protect against logical
errors, not against losing the volume.

**Backups from a replica.** `target: prefer-standby` (CloudNativePG's `target`) on
`spec.backup`, a `FirebirdBackup` or a `FirebirdScheduledBackup` takes backups to S3 from a
replica instead of the primary, so the primary carries no backup load: `gbak` reads the read-only
replica and streams a logical backup to the Job pod, and a physical backup runs `nbackup` in the
replica's server, its file copied through the replica's segment server. The replica is the ready,
unfenced, non-lagging one with the lowest ordinal (a scheduled backup keeps using it while it stays
healthy); without one the backup runs on the primary. Server-side files belong on the primary's
volume, so those backups always run on the primary. `status.instance` of a `FirebirdBackup` names
the instance it ran on. An `nbackup` chain lives in the backup history of the database it was
taken on, so the schedules of one chain should share a target: a level 1 or 2 on an instance
without a level 0 fails ("Cannot find record ... backup level 0"). A physical restore clears the
replica mode a backup taken on a replica carries, so the restored database is writable.
For point-in-time recovery, the replica's segment server takes the `nbackup` with the segment
puller paused and every received segment applied, and keeps the replica's control file with it
(`<file>.nbk.ctl` next to the object): the primary's segment the copy reflects, and the
transactions it had in progress. The recovery continues the journal from there. The synchronous
standby receives changes outside the journal, so its backups carry no position and cannot be
used for point-in-time recovery.

**Retention.** `retentionPolicy` (`<n>d`, `<n>w` or `<n>m` for 30 days, as in CloudNativePG) on
`spec.backup` or a `FirebirdScheduledBackup` is enforced for backups to S3: after each
upload the Job deletes the schedule's objects (`backup-<schedule>-<timestamp>.fbk` under its
prefix) older than the window, always keeping the newest one, so a stopped schedule never loses
its last backup. Other schedules and other objects are never touched. Server-side logical
backups (`backup-<schedule>-<timestamp>.fbk` in the primary's data directory) are pruned the same
way after each backup (and its verification), listed and deleted through the primary's backup file
server.

`nbackup` series (`nbackup-l<level>-<schedule>-<timestamp>.nbk`, in S3 or on the primary) are pruned along their chains: a level 1 or 2 backup builds on the latest earlier level 0
or 1 of the database, of any schedule, and the Job reads these chains from the primary's
`RDB$BACKUP_HISTORY`. An expired file is only deleted when no kept backup's chain needs it: a
weekly level 0 stays while a daily level 1 built on it is kept. Backups of a schedule stored in
another location, taken on demand or by hand, and files the history does not know, count as
kept; so keep the schedules of one chain in the same location (bucket and prefix, or the primary's
data directory), or their bases are only freed when those backups' schedule is gone.

**Verification.** `verify: true` on a `FirebirdBackup`, a `FirebirdScheduledBackup` or
`spec.backup` restores every logical backup into a scratch database and runs a full validation;
a backup that does not restore or validate fails its Job. A backup to S3 is checked in the Job's
work volume before it is uploaded (so a bad backup is never stored; the volume needs room for the
backup and the restored database). A server-side backup is restored next to itself on the
primary through its service manager (`.verify-<name>.fdb`, temporary disk space and load on the
primary), validated online and dropped. A verified `FirebirdBackup` reports `status.verified`.

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdBackup          # one-off; FirebirdScheduledBackup takes a cron schedule
metadata:
  name: before-upgrade
spec:
  clusterName: my-cluster
  s3:                         # optional; omit to keep the backup on the primary
    bucket: firebird-backups
    prefix: my-cluster
    endpoint: https://s3.example.com
    secretRef:                # optional: without it, credentials come from the pod (see below)
      name: s3-credentials    # AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
---
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdRestore
metadata:
  name: inspect-before-upgrade
spec:
  clusterName: my-cluster
  backupName: before-upgrade  # or backupPath (+ s3 and/or incrementalBackupPaths for nbackup chains)
  targetDatabase: before-upgrade.fdb
```

**Restore drills** (since v0.199.0). `verify` checks each backup as it is taken; a drill checks,
later and on its own schedule, that what the schedule keeps still restores. `restoreDrill` on a
logical or (since v0.207.0) physical `FirebirdScheduledBackup` (to an object store, or server-side) starts a Job at each time of
its cron schedule: it takes the newest backup of the schedule's series
(`backup-<schedule>-<timestamp>.fbk`), copies it into the Job's work volume (from the bucket, or
from the primary through its segment server), restores it there with the embedded engine
(`gbak -c`) and runs a full validation (`gfix -v -full`), then removes both. Nothing is restored on
the instances; the work volume needs room for the backup and the restored database.

The drill of a **physical** schedule restores the whole chain (`nbackup -R`): the newest
`nbackup-l<level>-<schedule>-<timestamp>.nbk`, and for a level 1 or 2 the files it builds on,
whichever schedule or `FirebirdBackup` took them. They have to be where the schedule keeps its own
backups (the same bucket and prefix, or the data directory). The base is not simply the newest
earlier file of the level below: `nbackup` takes it from the backup history of the instance it ran
on, which differs after a failover. So the drill compares the GUIDs in the files, trying at most
ten per level: the cluster's own first, then the newest. `status.restoreDrill.lastResult.baseBackups`
names the files used. A drill that fails with `its level 0 base {...} is not in ...` means that the
increments kept there cannot be restored.

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdScheduledBackup
metadata:
  name: nightly
spec:
  clusterName: my-cluster
  schedule: "0 2 * * *"
  retentionPolicy: 30d
  restoreDrill:
    schedule: "0 4 * * 0"     # Sundays at 04:00 UTC
```

The outcome is recorded in `status.restoreDrill` (`lastScheduleTime`, `nextScheduleTime`,
`lastJobName`, `lastSuccessfulTime`, and `lastResult`: the Job, when it ended, `Succeeded` or
`Failed`, the backup, how long it took and the restored database's size, or why it failed: no
backup of the series, one that cannot be fetched, does not restore or does not validate), as a
`RestoreDrillSucceeded` or `RestoreDrillFailed` (warning) event, and as the metrics
`firebird_restore_drill_last_outcome` and `firebird_restore_drill_last_success_timestamp_seconds`.
A drill is skipped while the previous one runs, and none starts while the schedule is suspended or
the cluster hibernated; a failed drill is not retried (the Job's `backoffLimit` is 0) and finished
Jobs are deleted after a week. Volume snapshot schedules are refused (CRD rule and
webhook); drills of those and of point-in-time recovery remain in TODO.md.

The status of each resource follows its Job (`Running`/`Restoring`, then `Completed` or
`Failed`); a backup reports its `location`. A restore always creates a **new database file**
next to the cluster database (default `restore-<name>.fdb`) and refuses to overwrite the cluster
database. A physical restore that fails (e.g. an increment that does not belong to the chain)
removes its partial database, which `nbackup` leaves locked, so the Job's retries start clean; a
target file that existed before is never touched: the operator refuses a restore into an existing
file before it creates the Job (status `Failed`, `already exists on <pod>`), and so does the
admission webhook when the restore is applied. To replace a database, bootstrap a new cluster from the backup:

```yaml
spec:
  bootstrap:
    recovery:                 # restore a gbak backup from S3 (sourcePath is the object key)
      sourcePath: backup-before-upgrade.fbk
      s3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }
    # or clone a running cluster by streaming gbak from its Service:
    # clone: { sourceCluster: my-cluster, namespace: prod, superuserSecret: { name: prod-su } }
```

When the source cluster has `networkPolicy.enabled`, its generated NetworkPolicy admits the
instance pods of every cluster that clones from it (matched by namespace and cluster label, port
3050 only), so a clone works without widening `ingressFrom`. The source is reconciled as soon as
the clone is created, before the clone's instances copy the database.

**S3 without static keys.** `s3.secretRef` is optional everywhere (backups, scheduled backups,
restores, bootstrap recovery, journal archiving). Without it the agent uses the credentials of
its pod, typically workload identity (EKS IRSA or Pod Identity) through a service account set with
`spec.serviceAccountName` (CloudNativePG 1.29). The instance pods and every Job the operator runs
for the cluster use that service account. Since v0.195.0 (CloudNativePG #11115) none of them mounts
its token (`automountServiceAccountToken: false`): only the primary Lease's holder calls the
Kubernetes API, with a projected token of its own, and workload identity brings its own token
(EKS, AKS) or uses the metadata server (GKE). An existing cluster takes the setting with its next
rolling update, not with one of its own:

```yaml
spec:
  serviceAccountName: firebird-backups   # existing ServiceAccount, e.g. annotated with an IAM role
  backup:
    enabled: true
    s3: { bucket: firebird-backups, region: eu-west-1 }
```

**Server-side encryption of the S3 objects** (v0.151.0, CloudNativePG #11775). Every S3
configuration (backups, scheduled backups, restores, bootstrap recovery, journal archiving,
replica clusters) takes one of:

- `encryption: AES256` (SSE-S3) or `encryption: aws:kms` (SSE-KMS), with `kmsKeyId` for a
  customer-managed key (id, ARN or alias) instead of the AWS-managed one. The objects written get
  `--sse` (and `--sse-kms-key-id`); reading them needs no setting. Without `encryption` the
  bucket's default encryption applies.
- `sseCustomerKey` (SSE-C): a Secret holding the 32-byte key itself, under `SSE_C_KEY` or the
  given `key`. It is mounted read-only into the S3 client containers (never into the Firebird
  ones) and sent with every upload and download (`--sse-c AES256 --sse-c-key fileb://...`).
  S3 keeps no copy of it.

```yaml
# head -c 32 /dev/urandom > sse-c.key
# kubectl create secret generic backup-sse-c --from-file=SSE_C_KEY=sse-c.key
spec:
  backup:
    enabled: true
    s3: { bucket: firebird-backups, region: eu-west-1, sseCustomerKey: { name: backup-sse-c } }
```

**An SSE-C key must never change.** Every object written with it can only be read with the same
key, so a backup, a journal segment or a restore source written with an earlier key fails to
download. Keep the key as long as any object written with it is kept (a backup within its
retention, the journal archive a point-in-time recovery or a replica cluster reads), and keep a
copy outside the cluster: losing it loses those backups. To move to a new key, write to a new
bucket or prefix with it. Every configuration that reads the same objects (a restore source,
`bootstrap.recovery.s3`, `pointInTime.journalS3`, a replica cluster's `replica.journalS3`) names
the same key. `encryption` and `sseCustomerKey` cannot be combined.

**Azure Blob Storage and Google Cloud Storage** (v0.189.0, CloudNativePG's `azureCredentials` and
`googleCredentials`). `azureBlob` or `gcs` instead of `s3` on a `FirebirdBackup`, a
`FirebirdScheduledBackup`, `spec.backup`, a `FirebirdRestore` and `bootstrap.recovery`: backups,
their retention, restores (logical, physical, and the backup chain of a point-in-time recovery)
and bootstrapping go to the store over its own API, through `fb-agent objects` in the cluster's
image (docs/object-stores.md). At most one of `s3`, `azureBlob` and `gcs` is set. A restore of a
`FirebirdBackup` reads its store, and `status.location` names it
(`azure://<account>/<container>/<key>`, `gs://<bucket>/<key>`). Both services encrypt every object
at rest, with a customer-managed key set on the account or the bucket, so S3's `region`,
`encryption`, `kmsKeyId` and `sseCustomerKey` have no equivalent.

The journal archive too (v0.190.0): `replication.journalArchiveAzureBlob` or
`replication.journalArchiveGCS` instead of `journalArchiveS3` (declarative databases' segments
under `journals/<file>/` as in S3), and `pointInTime.journalAzureBlob` or `pointInTime.journalGCS`
instead of `journalS3` on a `FirebirdRestore` or `bootstrap.recovery`; a point-in-time recovery
without one replays the cluster's archive, whichever its store.

Replica clusters follow an archive in any of them (v0.191.0): `replica.journalAzureBlob` or
`replica.journalGCS` instead of `replica.journalS3` (exactly one of the three), bootstrapped from
the source's nbackup chain in `bootstrap.recovery.s3`, `azureBlob` or `gcs`. The follower sidecar
reads Azure Blob and GCS through the agent; without a Secret for an Azure archive, the instance pod
is labelled for AKS workload identity while it follows.

```yaml
spec:
  backup:
    enabled: true
    schedule: "0 2 * * *"
    retentionPolicy: 30d
    # a Secret with AZURE_STORAGE_ACCOUNT_KEY (the account key) or AZURE_STORAGE_SAS_KEY (a SAS
    # token); without secretRef the pods use AKS workload identity (they are labelled
    # azure.workload.identity/use: "true", spec.serviceAccountName is the identity's) or a
    # managed identity. endpoint: the account's Blob endpoint, if not
    # https://<storageAccount>.blob.core.windows.net
    azureBlob: { storageAccount: mybackups, container: firebird, prefix: prod, secretRef: { name: azure-creds } }
---
  bootstrap:
    recovery:
      sourcePath: nightly/backup.fbk
      # a Secret with APPLICATION_CREDENTIALS, a service account's JSON key, mounted as a file;
      # without secretRef, Application Default Credentials (GKE workload identity through
      # spec.serviceAccountName)
      gcs: { bucket: firebird-backups, prefix: prod, secretRef: { name: gcs-creds } }
```

Tested in the kind CI against Azurite (backups, restores, retention, the journal archive,
point-in-time recovery, a replica cluster), fake-gcs-server (restores and bootstrap) and a real
Google Cloud Storage bucket. No emulator takes the uploads `object_store` makes to GCS (its XML
API), so one job writes there: backups, retention, the journal archive, a point-in-time recovery
and a bootstrap. It runs when the repository has the `GCS_CI_KEY` secret (a service account's
JSON key, Storage Object Admin on the bucket) and the `GCS_CI_BUCKET` variable, under
`ci/<run>-<attempt>/`, deleted at the end.

**Pod settings and inherited metadata** (v0.106.0, CloudNativePG `priorityClassName`,
`schedulerName`, `imagePullPolicy`, `imagePullSecrets` and `inheritedMetadata`). Every pod of the
cluster, the instances' and those of the operator's Jobs, gets the priority class, the scheduler
and the image pull secrets, and each of its containers the pull policy. `inheritedMetadata` labels
and annotations are copied onto the StatefulSet, the instance pods and volumes, the default
Services, the PodDisruptionBudget, and the Jobs and CronJobs with their pods; the operator's own
keys win (`app.kubernetes.io/name`, `component`, `managed-by` and `firebird.cloudnative-firebird.io/`
keys cannot be inherited), and `serviceAnnotations` win over inherited annotations on the Services.
New keys reach existing volumes and Services in place; the instance pods take them, and changed pod
settings, with a rolling restart (primary last). Keys removed from `inheritedMetadata` stay on
existing resources.

```yaml
spec:
  priorityClassName: database-critical
  imagePullPolicy: IfNotPresent
  imagePullSecrets:
    - name: registry-credentials
  inheritedMetadata:
    labels: { team: payments }
    annotations: { sidecar.istio.io/inject: "false" }
```

**Temporary space** (v0.111.0, CloudNativePG `ephemeralVolumesSizeLimit` and `ephemeralVolumeSource`).
Firebird writes the sort and temporary files that do not fit in memory to `TempDirectories`
(`/tmp`, the container's writable layer, by default). With `ephemeralVolumesSizeLimit.temporaryData`
they go to an emptyDir of that size, or with `ephemeralVolumeSource` to a generic ephemeral volume
(a PersistentVolumeClaim of the pod, deleted with it, e.g. on a fast storage class), mounted at
`/firebird-temp` with `TempDirectories` pointing there (a `TempDirectories` in `config.settings`
wins). A large sort then neither fills the node's disk nor gets the pod evicted for it. The two are
mutually exclusive; changing them rolls the instances.

```yaml
spec:
  ephemeralVolumesSizeLimit:
    temporaryData: 4Gi
  # or
  ephemeralVolumeSource:
    volumeClaimTemplate:
      spec:
        storageClassName: fast-local
        accessModes: [ReadWriteOnce]
        resources: { requests: { storage: 20Gi } }
```

**Environment and extra files** (v0.109.0, CloudNativePG `envFrom` and `projectedVolumeTemplate`).
`spec.envFrom` turns the keys of ConfigMaps and Secrets into environment variables of the Firebird
container (a `prefix` each, `optional` references); `spec.env` and the operator's own variables
take precedence. Firebird settings can come this way too (`FIREBIRD_CONF_<key>`, as with
`config.settings`). `spec.projectedVolumeTemplate` (a Kubernetes projected volume: Secrets,
ConfigMaps, the downward API, service account tokens) is mounted read-only at `/projected` in the
Firebird container, e.g. for client certificates or UDR configuration. The sidecars get neither.
Changing either rolls the instances (primary last).

```yaml
spec:
  envFrom:
    - configMapRef: { name: app-settings }
    - secretRef: { name: app-keys }
      prefix: KEY_
  projectedVolumeTemplate:
    sources:
      - secret: { name: client-certs, items: [{ key: tls.crt, path: certs/client.crt }] }
```

**Startup, shutdown and probes** (v0.107.0, CloudNativePG `startDelay`, `stopDelay`,
`smartShutdownTimeout` and `probes`). `stopDelay` sets the instance pods'
`terminationGracePeriodSeconds`. `smartShutdownTimeout` adds a preStop hook to the server: a
stopping pod is already out of the Services, and the hook waits up to that many seconds for the
remote client attachments to end (the operator's sidecars and probes, attached through localhost,
do not count) before the server gets its signal. A Firebird database shutdown is not used for this:
it is recorded in the database header and is how instances are fenced. `smartShutdownTimeout` must be
below `stopDelay` (30 seconds if unset). The sidecars (segment server and puller, Lease holder)
keep running until the server has stopped, so replicas keep fetching the
primary's segments meanwhile, and automatic failover waits for a primary being deleted until its
smart shutdown is over (`smartShutdownTimeout` and 10 seconds after the deletion); the failover delay
counts from then. Before v0.107.0 the sidecars ignored the stop signal and every instance took its
whole grace period to stop. `startDelay` adds a startup probe on the server port, so a
slow start (a large database after a crash) is not cut short by the liveness probe. `probes`
overrides the timings of the liveness, readiness and startup probes. All are unset by default;
changing them rolls the instances (primary last).

**Liveness** (v0.196.0, CloudNativePG #11358). The server's liveness probe is a round trip to its
service manager (`fbsvcmgr localhost:service_mgr info_server_version`), every 10 seconds with a
10-second timeout: six failures in a row, a minute, restart the container. A port check passed for
a server whose listener still accepted connections while nothing answered. Any answer of the
server is alive, its refusals too: a fenced instance (its database shut down) answers, and so does a
server that no longer takes the container's password. Only a refused or broken connection, or no
answer in time, fails. The segment server's sidecar (`segment-server`, or `backup-files` without
replication) answers a `HEALTH` request from `fb-agent health` every 20 seconds, and is restarted
after two minutes without an answer; unlike every other request, `HEALTH` does not count as a
peer's contact for the isolation check. The puller and a replica cluster's archive follower have
no probe: their reads time out (60 seconds per request), and a long seeding or a large segment
would look like a hang. Moving to v0.196.0 rolls every cluster's instances once, primary last.

```yaml
spec:
  stopDelay: 300
  smartShutdownTimeout: 120
  startDelay: 1800
  probes:
    readiness: { periodSeconds: 10, failureThreshold: 6 }
```

**Pausing a resource.** The annotation `firebird.cloudnative-firebird.io/reconciliationDisabled:
"true"` on a `FirebirdBackup`, `FirebirdScheduledBackup`, `FirebirdRestore`, `FirebirdUser` or `FirebirdRole`
(CloudNativePG 1.29 `cnpg.io/reconciliationDisabled`) makes the operator leave it, its status and
its Jobs / CronJob alone until the annotation is removed; a new backup or restore created with it
does not start. Deleting a paused `FirebirdUser` or `FirebirdRole` keeps the Firebird user or role
(as with `retain`).
**Pausing a cluster** (since v0.113.0 also by annotation, CloudNativePG's `cnpg.io/reconciliationLoop`).
`spec.suspended: true`, the annotation `firebird.cloudnative-firebird.io/reconciliationLoop: disabled`
(`kubectl firebird reconcile off <cluster>`, and `reconcile on` to resume) or
`firebird.cloudnative-firebird.io/reconciliationDisabled: "true"` stop the operator from changing
anything of the cluster, for manual maintenance: no rolling update, switchover, failover, re-seed or
resource update, even for an invalid spec. What already runs keeps running (the instances, their
Services, the scheduled CronJobs). The phase is `Paused` with a `Paused` condition naming the cause,
and `ReconciliationPaused` / `ReconciliationResumed` events mark the transitions; spec changes made
meanwhile are applied when it resumes.
**Annotation values the operator ignores** (since v0.197.0, CloudNativePG #11968). Only the values
above act (compared trimmed and in any case): `reconciliationLoop: off` or `reconciliationDisabled:
"yes"` pause nothing. The webhook warns when such a value is set or changed, on an update that
changes nothing else too, for `reconciliationDisabled` on every resource and `reconciliationLoop` and
`agent` on clusters; it admits them all the same. A pod's `reseed` annotation with another value than
`true` or `volume` gets a `ReseedAnnotationIgnored` Warning event on its cluster, once per pod and
value.

With replication enabled, only the primary bootstraps; replicas are then seeded by replication.
With `replication.journalArchiveS3`, a CronJob copies archived journal segments from the
primary's segment server to `<prefix>/journals/`, each with an empty marker object
`<segment>.archived-<YYYYMMDDTHHMMSSZ>` recording when the primary archived it.
The highest segment the Job listed for upload is kept in `status.journalArchiveSequence`. A
replica promoted by a failover continues its journal after it, even when it applied fewer
segments of the lost primary: otherwise its first segments would take the names of segments the
old primary had already uploaded (Firebird 4 and 5 segment names carry no GUID), and the Job
would skip them as uploaded. The promoted instance records the switch, and the Job uploads it
as an empty marker object `<database>.lineage-<P>-<U>`: segments P+1..U are the lost primary's,
not in the history of the segments after U. Point-in-time recovery to a target after the
failover skips them: it replays up to P, restarts the replay after U (transactions still open at
P are rolled back, as on the promoted replica) and continues with the new primary's segments. A
target before the failover replays the lost primary's segments as they were. A backup taken on
the lost primary after segment P cannot reach a target after the failover (refused).

**Point-in-time recovery.** A physical restore with `pointInTime` replays the archived journal on
top of an `nbackup` chain (taken on the primary, or on an asynchronous replica), up to a target:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdRestore
metadata:
  name: before-the-bad-deploy
spec:
  clusterName: my-cluster
  restoreType: physical
  backupPath: nbackup-l0-weekly-20261001T000000Z.nbk
  incrementalBackupPaths: [nbackup-l1-daily-20261004T000000Z.nbk]
  s3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }
  pointInTime:
    targetTime: "2026-10-04T10:15:00Z"   # or targetSegment: 1234; neither: every archived segment
    # journalS3: {...}                   # default: the cluster's replication.journalArchiveS3
```

The restore Job restores the chain into a scratch database in the Job pod, keeping its
replication sequence (`nbackup -SEQ -R`), makes it a read-only replica and lets a private Firebird
server in the pod apply the archived segments to it, like a replica would. It then makes the
database a normal one and restores it into the target database on the primary, like any physical
restore. The `nbackup` lock switches the journal to a new segment, so the segments after the
backup's sequence hold exactly the later changes; transactions still open in the backup are
replayed from their first segment (the Job fetches earlier segments when one started before the
backup). The Job checks that no transaction complete in the backup has changes after it.

`targetTime` recovers every segment archived at or before it, and the next segment up to the
target: the journal has no timestamps, so the primary's segment server samples the segments
being written every second and keeps "<time> <length>" recovery points per segment, which the
journal archive Job uploads as `<segment>.points`. The header length of a segment only grows by
whole writes (a commit's blocks), so the restore cuts the next segment at its last recorded
length at or before the target (header length set, file truncated) and replays it too: the
recovery point is within about a second of the target. Segments without points (archived before
v0.60.0, or by a primary of an older version) are applied whole, so the recovery point is then up
to `replication.archiveTimeoutSeconds` (plus the archive delay) before the target. Transactions
not committed by the recovery point are rolled back. `targetSegment` and the latest point apply
whole segments. Once a replay is done the Job stops its Firebird server with SIGTERM and, when it
has not exited within 30 seconds (`SERVER_STOP_TIMEOUT`), with SIGKILL (since v0.111.1: a Firebird 4
server sometimes hung on SIGTERM there, and the Job with it). A target before
the backup fails the restore. The Job pod needs room for the database twice (scratch database and
its level-0 copy) plus the chain and the segments. Segments uploaded before v0.45.0 have no
marker: their upload time stands in for the archive time, which only makes `targetTime` more
conservative. Server-side chains work too (`backupPath` names directly in the data directory).

**Bootstrapping a cluster to a point in time.** A new cluster can start from the recovered
database instead (CloudNativePG's `bootstrap.recovery` with a recovery target):

```yaml
spec:
  instances: 3
  replication: { enabled: true, journalArchiveS3: { bucket: firebird-backups, prefix: my-cluster-restored } }
  bootstrap:
    recovery:
      sourcePath: nbackup-l0-weekly-20261001T000000Z.nbk          # nbackup level 0 object key
      incrementalPaths: [nbackup-l1-daily-20261004T000000Z.nbk]
      s3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }
      pointInTime:
        targetTime: "2026-10-04T10:15:00Z"
        journalS3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }
```

Before the StatefulSet exists, the operator creates the first instance's volume (under the
StatefulSet's claim name, so the StatefulSet adopts it) and runs the Job `<cluster>-pitr-recovery`
on it (as the Firebird user, with `fsGroup` making the new volume writable). The Job replays the
journal as above and leaves the database where a restored one is expected; the cluster stays
`Creating` ("Recovering the database to a point in time") until it completes. The instances then
start as for any bootstrap: with replication the primary enables publication on it and the other
instances are seeded from it. A failed Job leaves the cluster `Degraded`; delete the Job to retry.
`journalS3` is required here and must not be the new cluster's own `journalArchiveS3` (it would
archive its segments over the ones it recovers from); more than one instance needs replication.

### Replica Clusters (v0.91.0)

A replica cluster follows another cluster, its source, through the source's journal archive in
S3, as CloudNativePG's replica clusters do: for disaster recovery in another namespace, region or
Kubernetes cluster, with nothing connecting to the source itself. Its instance is a read-only
replica of the source database until it is promoted.

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdCluster
metadata:
  name: my-cluster-dr
spec:
  instances: 1                      # one instance while it follows; scale it after the promotion
  replication: { enabled: true }
  replica:
    enabled: true                   # false promotes it
    pollIntervalSeconds: 30         # default
    journalS3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }  # the source's journalArchiveS3
  bootstrap:
    recovery:                       # the source's nbackup chain in S3 (no pointInTime)
      sourcePath: nbackup-l0-weekly-20261001T000000Z.nbk
      incrementalPaths: [nbackup-l1-daily-20261004T000000Z.nbk]
      s3: { bucket: firebird-backups, prefix: my-cluster, secretRef: { name: s3-credentials } }
```

- **Bootstrap.** The point-in-time recovery Job (`<cluster>-pitr-recovery`) restores the chain
  and replays every archived segment after it, across the source's failovers, but leaves the
  database a read-only replica, with its replica control file in the instance's journal source
  directory. The source's journal archive must hold the backup's segment already (its journal
  archive Job runs after the backup); a Job that fails is retried by deleting it.
- **Following.** An `archive-follower` sidecar (the S3 client image) looks at the archive every
  `pollIntervalSeconds` and downloads the segments after the replica's position, which the
  Firebird replica server applies. `status.replicaCluster` shows the last segment applied and the
  last one archived (`appliedSegment`, `archivedSegment`, from the segment server's `FOLLOW`).
- **Failovers of the source.** A lineage marker in the archive (the replica the source promoted at
  segment P continued after segment U) stops the follower at P; once P is applied the operator
  restarts the instance, whose init container moves the position after U (transactions still open
  at P are rolled back: they never committed in the new lineage) and the follower continues with
  the new primary's segments (`ReplicaClusterRepositioning`). A replica that applied segments of
  the lost primary after P cannot follow the new lineage (as with PostgreSQL timelines): it is
  reported (`ReplicaClusterFollowFailed`) and needs a new bootstrap.
- **Promotion.** `replica.enabled: false` promotes the instance once (`ReplicaClusterPromoting`,
  `ReplicaClusterPromoted`, phase `Promoted`): the operator lists the switchover's promote
  directive for it and restarts it, and the replication init container makes the database a
  primary of its own, its journal continuing after the source's last segment it applied, with a
  new offline seed for replicas. The follower sidecar goes; scale the cluster up from there. Keep
  `spec.replica` (disabled) after the promotion: it records that the cluster was bootstrapped
  as a replica. Its own `replication.journalArchiveS3` must not be the source's.

While it follows, the database refuses writes: `FirebirdRole` and restores into it wait until the
promotion, and roles and grants come from the source. Users (`FirebirdUser`) are applied: the
security database of the instance is its own. The kind CI runs an S3 server in the cluster
(`rclone serve s3`), takes a base backup of a source cluster, bootstraps a replica cluster from it
and its archive, checks that a later change arrives and that writes are refused, and promotes it.

### Volume Snapshot Backups (v0.92.0)

A `volumeSnapshot` backup is a Kubernetes VolumeSnapshot of the primary's volume, taken online
like CloudNativePG's volume snapshot backups. A new cluster can bootstrap from it. This needs a
CSI driver that supports snapshots, plus the CSI snapshot controller and its CRDs.

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdBackup
metadata:
  name: my-cluster-snap
spec:
  clusterName: my-cluster
  type: volumeSnapshot
  volumeSnapshot:
    className: csi-snapclass        # VolumeSnapshotClass; the default class when unset
    lockTimeoutSeconds: 600         # default
    labels: { team: billing }       # optional, also annotations
```

- **Taking the backup.** A Job locks the primary's database for backup
  (`ALTER DATABASE BEGIN BACKUP`, as `nbackup -L`). The database file stops changing and new
  writes go to its delta file. The operator then creates the VolumeSnapshot (named after the
  backup) of the primary's PersistentVolumeClaim. Once the snapshot is cut (`creationTime`), a
  second Job unlocks the database (`END BACKUP` merges the delta back). The backup completes when
  the snapshot is `readyToUse`.
- **Status.** `status.volumeSnapshot` records the snapshot's name, the volume, `lockedAt`,
  `unlockedAt`, `creationTime`, `restoreSize` and `readyToUse`.
- **Failures.** A snapshot that fails, or that is not cut within `lockTimeoutSeconds`, fails the
  backup. The database is always unlocked; a snapshot not cut yet is deleted first, so it cannot
  be cut later from the unlocked volume. A database already in backup mode (an nbackup, another
  snapshot) is not locked again, and the backup fails. If the unlock Job fails, the backup reports
  that the database may still be locked (`ALTER DATABASE END BACKUP` releases it). A finalizer
  keeps a backup deleted mid-way until the database is unlocked.
- **Restrictions.** Snapshots are taken of the primary only (no `prefer-standby`, `s3`, `level` or
  `verify`), and not while the cluster is hibernated, upgrading or following as a replica
  cluster. A `FirebirdRestore` cannot read a snapshot backup: bootstrap a new cluster from it.

A `FirebirdScheduledBackup` with `type: volumeSnapshot` creates no CronJob. At each scheduled time
(UTC), the operator creates a FirebirdBackup named `<schedule>-<YYYYMMDDHHMM>`, labelled
`firebird.cloudnative-firebird.io/scheduled-backup`. A run is skipped while the schedule's
previous backup is still running. `retentionPolicy` deletes the schedule's backups that finished
before the window, together with their VolumeSnapshots, and always keeps the newest completed one.
Backups taken by hand and VolumeSnapshots of deleted FirebirdBackups are left alone.

**Schedule status.** Every `FirebirdScheduledBackup` records `status.lastScheduleTime` and
`lastSuccessfulTime` (from its CronJob, or from the snapshot backups it created, named in
`lastBackupName`), and since v0.126.0 `lastCheckTime`, when the operator last reconciled it, and
`nextScheduleTime`, the next time the schedule fires (UTC, to the minute; unset while
`suspend: true`), as CloudNativePG's `ScheduledBackup` does. `kubectl get firebirdscheduledbackup`
shows the last and next times as columns, and `kubectl firebird status` lists each schedule's next
run from it. Suspending or resuming a schedule (`spec.suspend`, `kubectl firebird schedule
off|on`) records a `ScheduleSuspended` or `ScheduleResumed` event on it (since v0.133.0;
`status.suspended` keeps the state of the last check), so `kubectl describe` shows when the
backups were paused.

**Bootstrap from a snapshot.**

```yaml
spec:
  instances: 3
  replication: { enabled: true }    # more than one instance needs replication
  storage: { size: 10Gi, storageClass: csi-hostpath-sc }   # at least the snapshot's restoreSize
  bootstrap:
    recovery:
      volumeSnapshot:
        name: my-cluster-snap       # a VolumeSnapshot in the cluster's namespace
        databaseName: mydb.fdb      # the database file on it; defaults to this cluster's
```

How the bootstrap runs:

1. The operator waits for the snapshot to be `readyToUse`. The cluster stays `Creating` with the
   reason, also when `storage.size` is smaller than the snapshot's restore size.
2. It creates the first instance's volume from the snapshot (`dataSource`, under the StatefulSet's
   claim name).
3. The Job `<cluster>-snapshot-recovery` prepares the database with the embedded engine, running
   with the instances' security context:
   - discards the delta file and fixes up the locked copy (`nbackup -F`), giving the database as of
     the lock;
   - brings it online if it was shut down;
   - turns replica mode and publication off;
   - removes the source's replication state;
   - moves the database where a restored one is expected.
4. The instances then start as for any bootstrap. With replication, the primary enables
   publication and the other instances are seeded from it.

The snapshot's security database comes along, so the source's users exist in the new cluster;
SYSDBA's password is set from the new cluster's `superuserSecret`. A snapshot of a database that
was not locked is used as a crash-consistent copy (noted in the Job's log). A failed Job leaves the
cluster `Degraded`; delete the Job to retry.

**Testing.** The lock, unlock and recovery scripts were run against the Firebird 4, 5 and 6
snapshot images:

- a row written while the database was locked is in the source but not in the copy;
- the copy validates, with publication off;
- the source's replication state is gone;
- a second lock is refused, and a repeated recovery does nothing.

The kind CI installs the CSI snapshot controller and the hostpath CSI driver. It takes a snapshot
backup of a replicated cluster and checks that the source is unlocked. It runs a schedule, then
bootstraps a two-instance cluster from the snapshot and checks its data and its replication.

### Users

Firebird users live in the **security database**, which the official image keeps on the container
filesystem. The operator moves it to the instance volume (`system/security.fdb`, seeded from the
image by the `security-db-init` container), so users survive pod restarts. SYSDBA is still managed
through `spec.superuserSecret`.

Users are declared as their own resources, like CloudNativePG's `DatabaseRole`:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdUser
metadata:
  name: app-user            # Firebird user APP_USER (or set spec.username)
spec:
  clusterName: my-cluster
  passwordSecret:
    name: app-user-password # key "password" (or passwordSecret.key); or password (below)
  roles: [reader]           # granted in the cluster database; others are revoked
  active: true              # false: the user cannot log in
  admin: false              # true: RDB$ADMIN in the security database
  reclaimPolicy: retain     # delete: drop the user when this resource is deleted
```

A Job applies the user to **every instance** (`CREATE OR ALTER USER`, each instance has its own
security database, which replication does not ship) and the role grants to the cluster database
(on the primary with replication, where they replicate; on every instance otherwise).
`status.instances` records the applied state per instance and volume, so scaled-up, re-seeded or
re-created instances get the user when they become ready, and a changed Secret is applied within
a resync interval. A failed Job (for example a role that does not exist) is retried after five
minutes; `kubectl logs job/fbuser-<name>` shows the error.

With `reclaimPolicy: delete`, deleting the resource drops the user from every ready instance and
revokes its grants. An instance that holds the user (per `status.instances`) but is not ready at
the time is waited for: the resource stays in phase `Dropping` (`status.droppedFrom` lists where
the user is gone) and the user is dropped there once the instance is ready again. After 15
minutes the finalizer is released and the drop is left pending (Warning event): it is recorded in
the ConfigMap `<cluster>-pending-user-drops`, the instance's `security-db-init` container drops
the user from its security database the next time it starts, before the server accepts any
connection, and once the instance is ready the operator drops it again through a Job
(`drop-users-<pod>`, in case it became ready without a restart) and clears the entry. A user that
a `FirebirdUser` declares again meanwhile is not dropped; an instance scaled away with its volume
deleted needs nothing.

#### Generated passwords (v0.140.0)

Instead of `passwordSecret`, a `FirebirdUser` can have the operator generate its password, as
CloudNativePG 1.31's `DatabaseRole` can:

```yaml
spec:
  clusterName: my-cluster
  password:
    mode: generate
    secretName: app-user-password # default "<name>-password"
    length: 32                    # default; 16 to 128 letters and digits
    duration: 2160h               # optional lifetime (hours, minutes, seconds)
    renewBefore: 168h             # optional; default a third of duration
```

The operator writes the password into a `kubernetes.io/basic-auth` Secret (keys `username` and
`password`) that the `FirebirdUser` owns, records when it was generated (the
`firebird.cloudnative-firebird.io/password-generated` annotation), and applies it like a password
from `passwordSecret`. Applications read the Secret. `status.password` shows the Secret, when the
password was generated and, with a duration, when it expires.

- **Renewal:** without `duration` the password is generated once and kept. With it, a new password
  is generated `renewBefore` ahead of the expiration and applied to every instance (a
  `PasswordRenewed` event). Firebird keeps one password per user, so clients still using the old
  one fail once the new one is applied: they must read the Secret again. That is why renewal is
  off by default.
- **An existing Secret:** a Secret of that name the `FirebirdUser` does not own is never
  overwritten or deleted. The user is `Failed` until `secretName` names another Secret, and the
  admission webhook warns about it.
- **Removal:** the Secret is owned by the `FirebirdUser`, so Kubernetes deletes it with the
  resource. With `reclaimPolicy: retain`, copy the password first if the Firebird user is to keep
  working. A deleted Secret is generated again with a new password.
- **Replica clusters:** passwords are generated there too. Each instance has its own security
  database, so a replica cluster's users are its own, unlike CloudNativePG's roles, which belong
  to the primary cluster.

Security notes: the password is read from the Secret inside the Job and only sent to the servers
as SQL text, where it can briefly show in `MON$STATEMENTS` or a trace session, to administrators
only (other users see just their own attachments). The services API is no better: a trace session
logs its user management requests with the password too (`-ADD <user> -PW <password>`, verified
with Firebird 5), and it would also put the password on the Job's command line. Users are not part
of `gbak` backups; keep the `FirebirdUser` objects (for example in Git) to re-create them on a
restored or cloned cluster.


#### Users created with SQL, and upgrades from before v0.12.0

A user created with plain SQL (`CREATE USER`, by an application or an administrator) exists only in
the security database of the instance it was created on: replication does not ship security
databases. Before v0.12.0 the security database was on the container filesystem, so such users were
lost on every pod restart, and a cluster upgraded from then starts with SYSDBA only.

`hack/users/unmanaged-users.sh <cluster> [-n <namespace>]` lists the users of a cluster that no
`FirebirdUser` manages, with the instances that have them. `--yaml` prints a `FirebirdUser` for each,
with its current active and admin flags and the roles it holds in the cluster database. They are
listed because a `FirebirdUser` revokes the roles it does not list. Firebird keeps password
verifiers, not passwords, so each resource refers to a Secret `<name>-password` you create with
the password the application uses. Applying the resource sets the user's password to the Secret's
value on every instance.

```sh
hack/users/unmanaged-users.sh my-cluster
# USER          ACTIVE   ADMIN  INSTANCES
# LEGACY_APP    yes      no     my-cluster-0
hack/users/unmanaged-users.sh my-cluster --yaml > users.yaml
kubectl create secret generic legacy-app-password --from-literal=password='...'
kubectl apply -f users.yaml
```

### Roles

A `FirebirdRole` declares a role of the cluster database and exactly the privileges it holds;
users get it through `FirebirdUser.spec.roles`:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdRole
metadata:
  name: reporting            # role REPORTING (or set spec.roleName)
spec:
  clusterName: my-cluster
  privileges:
    - privileges: [SELECT]
      object: { kind: table, name: orders }         # table or view: SELECT, INSERT, UPDATE, DELETE, REFERENCES, ALL
    - privileges: [EXECUTE]
      object: { kind: procedure, name: monthly_report }  # procedure, function, package: EXECUTE
    - privileges: [USAGE]
      object: { kind: sequence, name: report_seq }  # sequence, exception: USAGE
    - privileges: [SELECT]
      object: { kind: table, name: 'Sales 2026', quoted: true }  # created as CREATE TABLE "Sales 2026"
  reclaimPolicy: delete      # drop the role when this resource is deleted (default: retain)
```

A Job creates the role if it does not exist, then revokes everything the role holds and grants
the listed privileges in one transaction: privileges removed from the spec (or granted by hand)
are revoked, and none is ever missing in between. Memberships (users granted the role) are kept.
With replication the Job runs on the primary and the privileges replicate (`status.appliedHash`);
without it, every instance's database gets them (`status.instances`, applied again on a new
volume). Object names are regular identifiers (stored in upper case); `quoted: true` uses the
name exactly as written, for objects created with a delimited identifier (case-sensitive, with
spaces, punctuation or a reserved word such as `"ORDER"`). A Job that fails, for
example on an object that does not exist, is retried after five minutes (`kubectl logs
job/fbrole-<name>`). With `reclaimPolicy: delete` the role is dropped with its privileges and
memberships.

Role names follow SQL too: `roleName: reporting` is the role `REPORTING`, while a name in double
quotes is used exactly as written, e.g. `roleName: '"Sales Team"'` (a quote inside is written
`""`). `FirebirdUser.spec.roles` refers to such a role the same way (`roles: ['"Sales Team"']`).

### Managed Services (v0.96.0)

Besides its default Services, a cluster can have more, built from templates. This follows
CloudNativePG's `spec.managed.services`; typical uses are a `LoadBalancer` for the primary, or a
Service over every instance.

| Service | Selects |
|---|---|
| `<name>` | the primary with replication, every instance otherwise |
| `<name>-replica` | with replication the read-routable pods: the ready replicas (within the lag limit with routing), the primary when none qualifies; every instance without replication |
| `<name>-headless` | every instance, for the instances' DNS names |

```yaml
spec:
  replication: { enabled: true }
  managed:
    services:
      disabledDefaultServices: [ro]      # no <name>-replica
      additional:
        - selectorType: rw               # rw: the primary; ro: the replicas; r: every instance
          updateStrategy: patch          # default; replace deletes and recreates the Service
          serviceTemplate:
            metadata:
              name: my-cluster-lb
              labels: { team: dba }
              annotations: { service.beta.kubernetes.io/aws-load-balancer-internal: "true" }
            spec:
              type: LoadBalancer
              loadBalancerSourceRanges: ["10.0.0.0/8"]
              ports: [{ port: 3050 }]    # optional: the port number and a nodePort
```

**Selectors.**
- `rw` selects the primary, `ro` the read-routable pods (as `<name>-replica` does), `r` every
  instance.
- With replication, the operator keeps the instances' `role` and `read-routable` labels up to
  date for `<name>`, `<name>-replica`, `rw` and `ro`, even without read-only routing. `ro` needs
  replication.
- Without replication, `rw` selects every instance (each is a primary of its own).

**Building and updating.**
- The template's spec is used as it is, but the operator sets the selector and the Firebird port
  (target 3050).
- A changed template is merged into the Service (`patch`) or the Service is recreated
  (`replace`). Only what the template sets is compared, so fields the API server fills in, such as
  `clusterIP` or an allocated `nodePort`, are not differences.
- `status.managedServices` lists the Services the operator manages. One removed from the list is
  deleted. A Service of that name that the cluster does not own is left alone, with a
  `ManagedServiceConflict` warning.

**Validation.** The CRD and the operator's validation (also run by the webhook) refuse:
- a name listed twice, or the name of a default Service;
- a selector in the template;
- `ro` without replication;
- turning off any default Service but `ro`.

**Default Services.** `spec.serviceType` and `spec.serviceAnnotations` now also reach the default
`<name>` and `<name>-replica` Services after they were created. Annotations others added are kept.

**Testing.** Unit tests cover the selectors, the validation, the Service built and its comparison,
creating, patching, replacing, deleting, another owner's Service, the role labels and the default
Services' settings. The kind CI runs a replicated cluster with an `rw` NodePort Service and an `r`
Service, the replica Service turned off, and checks:
- the endpoints;
- a write through the `rw` Service;
- a template patched in place and one recreated;
- a removed Service deleted;
- the replica Service back once it is enabled again.

### Image Catalogs (v0.95.0)

An image catalog gives the Firebird image of each major version, like CloudNativePG's
`ImageCatalog` and `ClusterImageCatalog`. Clusters reference an entry instead of naming an image,
so you upgrade every cluster on a major version by editing one catalog:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdClusterImageCatalog      # cluster-wide; FirebirdImageCatalog is namespaced
metadata:
  name: firebird
spec:
  images:                              # one image per major version
    - { major: 4, image: "firebirdsql/firebird:4.0.6" }
    - { major: 5, image: "firebirdsql/firebird:5.0.3" }
---
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdCluster
metadata:
  name: my-cluster
spec:
  instances: 3
  storage: { size: 10Gi }
  imageCatalogRef:                     # mutually exclusive with imageName
    kind: FirebirdClusterImageCatalog  # default FirebirdImageCatalog, in the cluster's namespace
    name: firebird
    major: 5
```

**Resolving the image.** Each reconcile resolves the entry first and continues as if it were
`spec.imageName`. The resolved image is held in memory only; the spec is never written. A changed
entry therefore goes through everything a new `imageName` does:
- the image check;
- a rolling update with the primary last, or a refusal of an older on-disk structure (ODS);
- a major upgrade when the new image is a newer major (pointing `major: 5` at a 6 image, or
  changing the cluster's `major`).

The operator watches both catalog kinds, so a change reaches the clusters using it at once
(v0.98.0; before, at the next resync). Only the clusters whose own entry changed are reconciled:
the image the catalog gives their major version, or the reason it gives none (a catalog
created, deleted or made invalid). A catalog seen again after a watch restart, or seen first when
the operator starts with the image the cluster already runs, triggers nothing. `status.image` records the image in use, which the
operator's Jobs (backups, users, fencing) also use. `ImageCatalogChanged` reports a new image.

**Unresolvable entry.** If the catalog is missing or invalid, or has no image for the major
version, a running cluster stays on the image it had (`ImageCatalogUnresolved`, a warning). A new
cluster waits with `Ready=False` and that reason. The CRDs refuse a major version listed twice and
`imageName` together with `imageCatalogRef`. `kubectl firebird status` shows the image with its
catalog.

**Testing.** Unit tests cover the validation, the resolution, the image given to Jobs and the
reconcile paths: a namespaced and a cluster-wide catalog, a changed entry, a missing catalog for
a running and for a new cluster, and the image of a cluster without a catalog. The kind CI does
the following on each Firebird version:
1. Runs a cluster from a catalog.
2. Changes the entry and checks that the instance rolls over to the new image.
3. Deletes the catalog and checks that the cluster stays on its image.

### Declarative Databases (v0.94.0)

A `FirebirdDatabase` manages another database file of a cluster as its own resource, like
CloudNativePG's `Database`:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdDatabase
metadata:
  name: sales                 # file sales.fdb, unless spec.databaseName is set
spec:
  clusterName: my-cluster     # a cluster without replication
  databaseName: sales.fdb     # file in the data directory (immutable)
  pageSize: 16384             # immutable; the engine's default when unset
  characterSet: UTF8          # default character set (immutable; default UTF8)
  initSql: |                  # run once, right after the database is created on an instance
    CREATE TABLE orders (id INTEGER PRIMARY KEY);
  reclaimPolicy: retain       # delete: DROP DATABASE on every instance when the resource is deleted
```

**Creating it.** A Job (`database-<name>`) creates the database on every ready instance over the
network, as SYSDBA (`CREATE DATABASE`, then `initSql`, which is passed to `isql` from the
environment and never through the shell). A file that already exists there is adopted as it is,
without `initSql`.

**Status.** `status.instances` records the instances and the volumes the database is on, so an
instance whose volume is replaced gets the database again. `status.path` is the path clients
connect to (`my-cluster:/var/lib/firebird/data/sales.fdb`), and `kubectl firebird status` lists
the cluster's databases. A failed Job (an `initSql` error, say) is retried after five minutes.
The resource waits while the cluster is hibernated or upgrading.

**Deleting it.** With `reclaimPolicy: delete`, a finalizer drops the database from every instance
before the resource goes. An instance that holds it but stays unready for 15 minutes keeps its
file, with a warning event. `retain` leaves the files.

**Refused.**
- Replica clusters, by the admission webhook and the controller: a replica cluster follows the
  cluster database (`spec.databaseName`) of its source only.

**Replicated clusters (since v0.179.0; without an annotation since v0.185.0).** A
`FirebirdDatabase` is accepted on a replicated cluster that is not a replica cluster, up to 16 of
them ([docs/multi-database-replication.md](docs/multi-database-replication.md)). Until v0.185.0 it
needed the cluster annotation `firebird.cloudnative-firebird.io/replicated-databases:
experimental`, which is no longer read. The instances of a cluster are set up for these databases
(the agent's list, `init-databases.sh`) when the first one is created, which rolls them anyway, so
the operator upgrade changes nothing on the others. A cluster annotated before v0.185.0 with none
of them rolls once, out of that setup:

- the Job creates it once, on the primary;
- the cluster then lists it in `status.replicatedDatabases`, which gives it its own
  `replication.conf` section, journal, archive and seeds (`<replication dir>/databases/<file>/`)
  and rolls the instances once, replicas first and the primary last;
- the primary publishes it, and each replica is seeded with a copy of it from the primary and
  follows its journal. A replica whose seed was not ready at its restart is seeded by its puller
  within a minute.

Deleting one takes it off the list, and the instances roll once more. Each replica removes its
read-only copy and the database's replication files. The primary's file follows `reclaimPolicy`:
`delete` drops it once the primary no longer serves it, after its restart in that roll, and `retain`
keeps it. Each replica's lag in each of these databases is in
`status.replicationStatus.replicas[].databases`, and in the lag gauges with a `database` label.
The cluster database's series keep no `database` label (since v0.180.0).

A switchover or failover moves them with the cluster database (since v0.181.0):

- the switchover stops writes on every database of the old primary and waits for each replica to
  apply each database's last segment. It then promotes the target in place, database by database;
  one that cannot be promoted in place has the target restarted, and its init promotes it offline;
- the failover election ranks the replicas by the cluster database's position, then by their
  least position among these databases, so one still being seeded ranks below one that has them all;
- `FENCE` and `REJOIN` (the Lease holder, the isolation check, fencing) take every database of the
  instance down and back.

Back them up with `spec.database` on a `FirebirdBackup` or `FirebirdScheduledBackup`. Both
logical and physical backups are possible (physical ones since v0.182.0). With
`target: prefer-standby` a backup to S3 is taken on a replica, which is asked about the
database. Restore them with a `FirebirdRestore` into a new database file.

With `spec.replication.journalArchiveS3`, the journal archive Job also uploads each of these
databases' segments under `journals/<file>/` (since v0.183.0). A `FirebirdRestore` with
`pointInTime` from a physical `FirebirdBackup` of one of them replays that archive.

Refused while a cluster replicates these databases (since v0.184.0):

- a volume snapshot of it (a `FirebirdBackup` or `FirebirdScheduledBackup` of type
  `volumeSnapshot`): it would copy their files without their replication state;
- turning it into a replica cluster (`spec.replica`): a replica cluster follows the cluster
  database only;
- a new replica cluster following its journal archive (the same bucket and prefix, in the same
  namespace).
- The cluster's own database.
- A file another `FirebirdDatabase` of the same cluster manages (the older resource keeps it).
- The security database's name.

**Backing it up** (v0.100.0). A logical `FirebirdBackup` or `FirebirdScheduledBackup` takes the
database with `spec.database`, the name of a `FirebirdDatabase` of the cluster, instead of the
cluster database; `kubectl firebird backup my-cluster --database sales` does the same:

```yaml
apiVersion: firebird.cloudnative-firebird.io/v1
kind: FirebirdScheduledBackup
metadata:
  name: sales-nightly
spec:
  clusterName: my-cluster
  schedule: "0 2 * * *"
  database: sales             # the FirebirdDatabase's file, not spec.databaseName
  retentionPolicy: 14d
  s3: { bucket: backups, prefix: sales, secretRef: { name: s3-credentials } }
```

- Everything else is as for the cluster database: server-side or to S3, `verify`, retention,
  `status.location`. `status.databasePath` records the file backed up.
- A `FirebirdRestore` of the backup restores it into a new file (`targetDatabase`), as any
  logical backup.
- An on-demand backup waits (`Pending`) until the database is `Ready`. A database that does not
  exist or belongs to another cluster fails it; a schedule's CronJob is not created then.
- Physical backups and volume snapshots are refused with `database` (the CRD and the operator):
  nbackup chains and point-in-time recovery follow the cluster database, and a snapshot copies
  the whole volume, these databases included.

**Testing.**
- The Job script was run against Firebird 5: creating, adopting on a second run, page size,
  character set, `initSql`, and dropping.
- Unit tests cover the validation, the conflicts, the Jobs and every controller path.
- The kind CI creates two databases on a two-instance cluster and checks each instance, the
  plugin's listing and the webhook's refusal on a replicated cluster. It backs one up through the
  plugin, restores the backup into a new file and reads it, and checks the refusals (a physical
  backup, another cluster's database). It then deletes them: one dropped everywhere, one kept.

### Fencing

Fencing follows CloudNativePG: the `firebird.cloudnative-firebird.io/fencedInstances` annotation
holds a JSON list of instance names, `["*"]` fences every instance, and `[]` (or removing the
annotation) lifts the fence.

```bash
# fence one instance
kubectl annotate firebirdcluster my-cluster \
  'firebird.cloudnative-firebird.io/fencedInstances=["my-cluster-1"]' --overwrite
# lift all fences
kubectl annotate firebirdcluster my-cluster 'firebird.cloudnative-firebird.io/fencedInstances=[]' --overwrite
```

The Firebird server is the container's main process, so instead of stopping it the operator puts
the instance's database into **full shutdown** (`gfix -shut full -force 0`, through the service
manager) with a short Job: existing attachments are closed and no client, replica apply or backup
can attach. The pod and its volume stay, so the files can be inspected (`kubectl exec`). The
shutdown is stored in the database header and survives pod restarts. The readiness probe requires
the database to be online, so a fenced instance is not Ready and leaves the Services, read routing
and replica seeding. **A fenced primary is not failed over**: writes stop until the fence is
lifted. A fenced replica stops applying segments and catches up once unfenced.

`status.fencedInstances` lists the applied fences and the `Fenced` condition reports changes in
progress or failed Jobs (retried on the next reconcile). Upgrading the operator rolls existing
instances once, to switch them from the TCP readiness probe to the database-online probe.

### Events

The operator records Kubernetes events on its resources (CloudNativePG 1.29 / 1.30), so
`kubectl describe firebirdcluster my-cluster` and `kubectl get events` show what it did:

| Resource | Reasons |
|---|---|
| `FirebirdCluster` | `ImageCatalogChanged`, `ImageCatalogUnresolved` (warning); `ManagedServiceConflict` (warning); `SwitchoverStarted`, `SwitchoverPromoting`, `SwitchoverCompleted`, `SwitchoverFailed` (warning); `PrimaryNotReady`, `FailoverStarted`, `FailingOver`, `FailoverFailed` (warnings), `FailoverCancelled`, `FailoverHeld` (warning), `FailoverReleased`, `FailoverCompleted`, `PrimaryRejoined`, `PrimaryLeaseHeld`, `PrimaryLeaseDefaulted`, `PodAntiAffinityDefaulted`, `PrimaryLeaseMigrationStarted`, `PrimaryLeaseMigrated`, `PrimaryLeaseMigrationSkipped`; `SyncStandbyAttaching`, `SyncStandbyAttached`, `SyncStandbyDetaching`, `SyncStandbyDetached`, `SyncStandbyReplacing`, `SyncStandbyReplaced`, `SyncStandbyFailed` (warning); `TLSCertificateIgnored` (warning); `InstanceFenced`, `InstanceUnfenced`, `FencingFailed` (warning); `ReseedStarted`, `ReseedCompleted`; `RollingUpdate`, `RollingUpdateCompleted`; `ReplicaLagging`, `JournalBehindReplicas`, `ReplicaDiverged`, `PromotionHeaderRetried` (warnings); `VolumeResizing`, `VolumeResizeFailed` (warning); `ReplicaClusterRepositioning`, `ReplicaClusterFollowFailed` (warning), `ReplicaClusterPromoting`, `ReplicaClusterPromoted`; `ImageCheckStarted`, `ImageChecked`, `ImageRefused` (warning); `MajorUpgradeStarted`, `MajorUpgradeConverting`, `MajorUpgradeStarting`, `MajorUpgradeCompleted`, `MajorUpgradeFailed` (warning), `MajorUpgradeAbandoned`; `ReconcileFailed` (warning) |
| `FirebirdBackup` | `BackupStarted`, `BackupCompleted`, `BackupFailed` (warning) |
| `FirebirdScheduledBackup` | `ScheduleSuspended`, `ScheduleResumed`; `RestoreDrillStarted`, `RestoreDrillSucceeded`, `RestoreDrillFailed` (warning) |
| `FirebirdRestore` | `RestoreStarted`, `RestoreCompleted`, `RestoreFailed` (warning) |
| `FirebirdUser` | `UserApplied`, `UserFailed` (warning), `UserDropped` |
| `FirebirdRole` | `RoleApplied`, `RoleFailed` (warning), `RoleDropped` |
| `FirebirdDatabase` | `DatabaseCreated`, `DatabaseFailed` (warning), `DatabaseDropped` |

Events are recorded on transitions; a repeated event (e.g. the same reconcile error) increments
the count of the previous one for ten minutes, like client-go's event recorder.

### Read-Only Traffic Routing

With replication the operator labels every pod with `firebird.cloudnative-firebird.io/role`
(`primary` / `replica`), and the primary Service (`<name>`) selects only the primary pod
(since v0.97.0; before, without read-only routing, it selected every instance and could send a
write to a read-only replica). The pods are also labelled
`firebird.cloudnative-firebird.io/read-routable`, which `<name>-replica` selects: without
read-only routing the ready replicas, or the primary when no replica is ready (since v0.101.0;
before, it selected every instance, the primary included). With
`spec.replication.readOnlyRouting.enabled: true` only ready replicas whose replication
lag is within `maxLagSeconds` (default 30) are read-routable. Lag is read from the
`firebird.cloudnative-firebird.io/replication-lag-seconds` pod annotation, which the operator
publishes from its own measurement (see Replication Lag); replicas without a lag report are routed
on readiness alone. When no replica qualifies, reads fall back to the primary unless
`fallbackToPrimary: false`. Routing follows readiness changes as the operator sees them on
its instance pod watch, and lag changes on the reconcile every 30 seconds.

## Development

### Project Structure

```
cloudnative-firebird/
├── operator/               # TypeScript operator source
│   ├── src/
│   │   ├── types/          # CRD TypeScript type definitions
│   │   ├── controllers/    # FirebirdCluster and backup/restore controllers
│   │   ├── replication/    # Scripts shipped to instance pods (replication, journal archive)
│   │   ├── utils/          # Resource builders, logger
│   │   ├── plugin/         # kubectl-firebird, the kubectl plugin
│   │   ├── operator.ts     # Watch/event loop
│   │   └── index.ts        # Entrypoint
│   ├── tests/              # Unit tests (Vitest)
│   ├── Dockerfile
│   ├── package.json
│   └── tsconfig.json
├── config/
│   ├── crds/               # CRD YAML manifests
│   ├── samples/            # Example FirebirdCluster resources
│   └── deploy/             # Operator deployment manifests (RBAC, Deployment, etc.)
└── README.md
```

### Build

```bash
cd operator
npm install
npm run build
```

### Test

```bash
cd operator
npm test
```

The operator writes two Firebird-internal formats itself: the replica control file and the
`HDR_repl_seq` header clump. `hack/firebird-formats/verify.sh [image ...]` (Docker, the agent's
musl binary) checks the agent's `set-repl-seq` and `replica-control` against each image's own engine and replica server: the sequence the engine reports, and that the
replica server skips and applies segments exactly at the position the control file records. The
"Firebird formats" workflow builds the agent and runs it for Firebird 4, 5 and the 6 snapshot
when the agent or those scripts change, every week, and on demand for any image (`workflow_dispatch`).

### Run Locally (against a cluster)

```bash
cd operator
npm run dev
```

The operator uses `~/.kube/config` when `KUBERNETES_SERVICE_HOST` is not set (local development mode).

## Roadmap

For planned features inspired by [cloudnative-pg](https://github.com/cloudnative-pg/cloudnative-pg)—including automated failover, `nbackup` physical backups, PITR, `gfix` sweeping, and dedicated backup CRDs—see [ROADMAP.md](ROADMAP.md).

## Related Projects

[Kubebird](https://github.com/henryx/kubebird) is another Firebird operator: a single server per
`Instance`, with backups to a local volume. [docs/kubebird-comparison.md](docs/kubebird-comparison.md)
compares the two.

## License

Apache 2.0 — see [LICENSE](LICENSE).
