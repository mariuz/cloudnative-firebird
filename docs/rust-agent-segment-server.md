# Moving the segment server to the Rust agent (Phase 3 design)

Phase 3 of the [Rust agent roadmap](rust-agent-roadmap.md). The segment server
(`segment-server.pl`, about 1,150 lines, more than 30 commands) is the centre of an instance: the
journal archive, seeds, backup files, the promotion, the fences. This note says how it moves,
in which order, and what the steps done so far contain (v0.155.0 to v0.165.0).

*Since v0.170.0 the Perl server is deleted and the front mode with it: `fb-agent segment-server`
alone, on every cluster. What follows is the history of the move.*

## The approach: a front, with the Perl server behind it

*(Since v0.166.0 the Perl server is no longer behind it: see step 7. This is how it got there.)*

`fb-agent segment-server -- perl segment-server.pl` listens where the Perl server did. It reads
each request, checks its signature, and then either answers it itself or hands the connection,
with the request line as it came, to the Perl server it runs on a local port (3071).

```
puller / operator / Job ──► [TLS proxy] ──► fb-agent front ──► segment-server.pl (127.0.0.1:3071)
                                              answers: PING, LIST, GET, WAIT,     answers: the rest
                                                       STATE, VERSION, and
                                                       the instance's state,
                                                       the backup files,
                                                       the seeds, the fence,
                                                       nbackup, sync,
                                                       the promotion
```

Why a front instead of a second server or a rewrite in one go:

- **One command group at a time.** Each step moves a few commands behind the same port and the
  same protocol. Nothing else in the pod, the operator or the Jobs changes.
- **Every step can be compared.** The same requests go to the Perl server alone and to the
  front, and the replies must match (`tests/segment-server-front.test.ts`).
- **Going back is the annotation.** Without `firebird.cloudnative-firebird.io/agent: rust` a
  cluster runs the Perl server alone, as before.
- **The hard parts stay where they are proven** until their turn: the promotion with its file
  lock (ISSUES.md issue 10), the seeds, the isolation check and the recovery-point sampler, which
  the Perl server starts itself.

What the front does for every request:

- **Authentication.** It verifies the signature, the clock and the nonce as the Perl server does,
  and refuses with the same replies. A forwarded request is verified again by the Perl server,
  which keeps its own nonces: each sees a nonce once.
- **Contact.** The isolation check fences a primary that nothing has reached for
  `contactTimeoutSeconds`, from the time of the last authenticated request. The front records
  that time for the requests it answers itself; the Perl server does for the forwarded ones.
- **Forwarding.** The request line, anything the client already sent after it (an upload), then
  both directions until the Perl server closes. Uploads (STORE) and downloads (FILE, SEED) pass
  through unchanged.
- **Stopping.** In a container the signal reaches the front only. It passes SIGTERM on to the
  Perl server, which stops once the pod's Firebird server has stopped, and the front ends with
  it. If the Perl server dies, the front exits and the container restarts, as it did when the
  Perl server was the container's process.
- **Concurrency.** A thread per connection. An async runtime is not needed for a few dozen
  connections, and would be the largest dependency of the binary.

## Step 1 (v0.155.0): the journal's fast path, and waiting instead of polling

The front answers the four requests the pullers send all day:

| Request | Reply |
|---|---|
| `PING` | `OK` |
| `LIST` | the archived segments that are complete, one per line, then `.` |
| `GET <name>` | `OK <size>` and the bytes (the kernel copies the file to the socket) |
| `WAIT <seconds> [<name>]` | `OK new` as soon as a complete segment after `<name>` is archived, `OK timeout` after `<seconds>` (1 to 60) |

**WAIT is new, and it is what lowers replication lag.** A puller used to ask every
`POLL_SECONDS` (5): a segment waited 2.5 s on average before the next LIST saw it. The Rust
puller now asks the primary to tell it. Between two pulls it sends `WAIT <poll seconds> <last
segment>` instead of sleeping, and pulls as soon as the answer comes. Everything else it does on
each round is unchanged and still happens at least every poll interval: re-reading which
instance is the primary, the pause for a seed copy, the synchronous standby checks.

- A Perl segment server answers `ERR bad request` to WAIT. The puller then sleeps as before, and
  asks again about once a minute, since the primary may have been restarted with the front.
- The front looks at the archive every 100 ms while someone waits, once for all waiting pullers,
  and reads the directory again only when it changed.

Measured with `hack/bench/puller.sh` (removed in v0.170.0) (Firebird 5 image, a 16 MB segment every 2 s, poll 5 s),
three replicas side by side on one archive:

| | Perl puller, Perl server | Rust puller, Perl server | Rust puller, front (WAIT) |
|---|---|---|---|
| Archive to replica: median | 2.40 s | 2.48 s | 0.08 s |
| Archive to replica: longest | 5.04 s | 5.01 s | 0.16 s |
| Puller peak memory | 8.4 MB | 0.6 MB | 0.6 MB |

On an archive of 5,000 segments: ten pullers waiting for ten seconds cost the front 0.07 s of
CPU, a LIST takes 42 ms (62 ms from the Perl server), and the front's peak memory is 1 MB.

This is the time from the primary's archive to the replica's source directory. The whole lag
also has the journal's own archive timeout before it (`archiveTimeoutSeconds`: how long a
commit may sit in the active segment) and the replica's apply interval after it, which this
step does not change.

### Complete segments only

Firebird archives a segment by running `journal_archive_command`, a plain `cp` until v0.173.0
(since, a copy to `<segment>.tmp` and a rename). A listing made
during that copy saw the file, and a GET then sent what was there. Firebird's replica skips a
segment file shorter than the length in its header ("Skipping file ... as being too small"), and
the puller had recorded it as fetched: the replica would have waited for that segment for ever.
With a poll every five seconds the window was a few milliseconds per segment. With WAIT, which
answers the moment a file appears, it would have been hit regularly.

So a segment is listed, and ends a WAIT, only once its file holds the length its header
announces: the same rule the replica applies. An archived segment's file is exactly as long as
its header says (checked on Firebird 4, 5 and the 6 snapshot), and `cp` writes the header first.
A file without a segment header is listed as before. The front does this, and since v0.155.0
`segment-server.pl` does it for LIST too, so clusters without the agent are covered.

## Step 2, first part (v0.156.0): STATE from an attachment that stays open

STATE says whether the instance's database is online, shut down, or shut down by a fence. The
Lease holder asks every instance every few seconds, and the Perl server starts `fbsvcmgr` each
time. The front now keeps one service attachment to the pod's Firebird server and reads the
header statistics over it: the first use of the access layer chosen in
[rust-agent-firebird-access.md](rust-agent-firebird-access.md) (`firebird-wire`, pinned to one
version).

- **The same answers.** `OK online`; in full shutdown `OK shutdown`, or `OK fenced` /
  `OK fenced lease` when the fence's marker file is there. Firebird 6 refuses the statistics of
  a database in full shutdown ("database ... shutdown"); that is read as shut down, as the Perl
  server reads it.
- **When the front cannot tell, the Perl server is asked.** No attachment, an error it does not
  know, no answer within `LOCAL_QUERY_TIMEOUT_SECONDS` (10), or a call still in flight: the
  request is forwarded and answered with `fbsvcmgr` as before. So the front never answers
  worse than the Perl server, and a wrong guess is not possible: it answers only from statistics
  it received.
- **A deadline around every call.** The attachment lives in its own thread; a request waits for
  it at most the limit. The client library has no read timeout, so a hung server holds that
  thread, not the requests: they are forwarded while it is stuck.
- **Re-attaching.** The library closes the attachment after a server error, and a server restart
  breaks it. The next request attaches again (once per request), so a restart costs one
  forwarded or slower STATE.
- `NATIVE_STATE=false` in the container's environment turns it off (the front then forwards
  STATE). The operator does not set it.

`hack/agent/state.sh` runs the front with the Perl server behind it in the official images and
asks both, side by side, in every state: online, full shutdown, fenced by the Lease holder,
fenced by the isolation check, online again, online with a stale marker, the server stopped,
the server back. They agree on Firebird 4.0.7, 5.0.4 and the 6 snapshot. Time per STATE,
including the client process (about 2 ms):

| | Firebird 4 | Firebird 5 | Firebird 6 snapshot |
|---|---|---|---|
| Perl server (`fbsvcmgr` per request) | 72 ms | 71 ms | 90 ms |
| Front (persistent service attachment) | 2 ms | 2 ms | 21 ms |
| Front, after a server restart | 1 ms | 2 ms | 21 ms |

On the 6 snapshot the server opens the database for each statistics call when nothing else has
it open, which is the 21 ms; with another attachment open it is 5 ms. An instance in use is
the second case.

The binary grows from 0.5 MB to 1.0 MB (amd64; 0.9 MB arm64) and its dependency tree to 56
crates, all pure Rust.

## Step 2, second part (v0.157.0): the other requests about an instance

Twelve more requests are answered by the front. Eleven of them never asked Firebird: the Perl
server reads them from files on the instance's volume, and so does the front.

| Request | From |
|---|---|
| `HEADER` | the replication sequence in the database file's header page |
| `POSITION` | the primary's name, the promotion flag, the standby's flag, or the replica's control file and its fetched segments |
| `ARCHIVED` | the archived segments' headers and ages |
| `ISOLATION` | the fence's marker |
| `PRIMARYSEEN`, `FOLLOW`, `SYNCTO`, `LINEAGE`, `POINTS <segment>` | the small files the puller, the archive follower, the operator and the sampler keep |
| `TIMELINE`, `DIVERGED` | the timeline history (`<id> <branch>` lines, then `.`; the primary starts one at segment 0), and what the puller found when the primary's segments are of another timeline than its own (`OK none` or `OK <segment> <ours> <theirs>`; v0.201.0, `timeline.rs`) |
| `UPLOADED <segment>`, `RETAIN <segment>\|none` | written: the numbers the Perl server's pruning reads |
| `VERSION` | the server's version string, over the service attachment |

- **VERSION without a database attachment.** The Perl server runs `isql` and asks
  `ENGINE_VERSION` (about 90 ms). The front reads the server's version string
  (`LI-V5.0.4.1812 Firebird 5.0`) over the attachment it already has and takes the same three
  numbers: 1 ms, the same answer on Firebird 4.0.7, 5.0.4 and the 6 snapshot
  (`hack/agent/state.sh`). One difference: the front can answer while the database is shut
  down, where the Perl server says `ERR cannot read the engine version`. Without an
  attachment the request goes to the Perl server.
- **No database attachment was needed after all.** The plan for this step expected SQL. Reading
  the Perl server showed only VERSION asked the database, and the services give that too. So
  the agent still holds nothing that a full shutdown or a promotion would have to wait for.
- **An argument the Perl server refuses is passed to it**, so the refusal is in its words.
- **Writes stay compatible.** UPLOADED and RETAIN write the same files, a temporary name and a
  rename, which the Perl server's pruning reads on its next round.

`tests/segment-server-front.test.ts` asks the Perl server alone and the front the same requests
in each state of an instance: an empty primary, a primary with its records, a replica without
and with a control file, a synchronous standby, promoted in place.

## Step 3 (v0.158.0): the backup files

Backup and restore Jobs copy nbackup and gbak files to and from an instance's data directory
through its segment server. The front answers those requests now:

| Request | Reply |
|---|---|
| `FILES` | the backup files (`*.nbk`, `*.fbk`, `*.nbk.ctl`), sorted, then `.` |
| `EXISTS <name>` | `OK yes` or `OK no` |
| `FILE <name>` | `OK <size>` and the bytes (the kernel copies the file to the socket) |
| `STORE <name> <size>` | reads `<size>` bytes into a hidden partial file, renames it, `OK`; `ERR short write ...` and nothing left behind when the client stops early |
| `REMOVE <name>` | `OK` (also when the file is not there) |

- **Instances without replication.** They have no segment server but a `backup-files`
  container: the Perl server in its files-only mode (`FILES_ONLY`). With the annotation that
  container runs the front too, in the same mode: PING and the backup files are its own, and
  everything else goes to the Perl server, which refuses it as it does alone.
- **Errors of the system stay the Perl server's.** A file that cannot be opened, created or
  removed is reported with the system's error text. The front does not imitate that text: it
  passes such a request on before it has sent or read anything.
- **Not a speed-up.** A 1 GB download and upload take the same time through either (0.9 to
  4.5 s on the test machine, the disk decides), and the files are identical. The step is here
  because the commands have to move before the Perl server can go, and because uploads and
  downloads no longer pass through two processes.

## Step 4 (v0.159.0): the seeds

A new or re-seeded replica starts from a copy of the database, which it asks an instance for
(SEED), and then asks the primary where the transactions open in that copy begin in the
archive (TXNS, PLAN). The front answers all three now.

| Seed | From | How |
|---|---|---|
| `offline` | the primary | its bootstrap seed file, while every segment after it is still archived |
| `live` | the primary, when `allowLiveSeedFromPrimary` | a copy of the database file under the backup lock |
| `replica` | a ready replica | its puller paused, everything received applied, then a copy under the backup lock, sent with the replica's control file |

- **The agent's first SQL.** The backup lock (`ALTER DATABASE BEGIN BACKUP`, `END BACKUP`),
  the replication sequence and the database's GUID go through `firebird-wire`, where the Perl
  server runs `isql`. Each statement gets its own short attachment and a deadline
  (`LOCAL_QUERY_TIMEOUT_SECONDS`, `LOCAL_COMMAND_TIMEOUT_SECONDS`), in a thread of its own since
  the library has no read timeout. No attachment is kept: nothing of the agent's is in the way
  of a full shutdown or a promotion.
- **The same sequence.** The order of the Perl server is kept step for step: the pause flag
  and its acknowledgement, the wait until everything received is applied, the lock, the copy,
  the unlock whatever happened, the reply, the cleanup.
- **One copy at a time, across both servers.** The lock file (`.exclusive.lock`) is the one the
  Perl server takes for its nbackup and its promotion, which it still answers: a seed in the
  front and a promotion behind it wait for each other as before.
- **When the local server does not answer the agent** before anything was done (the sequence,
  the GUID), the request is passed to the Perl server. After the backup lock is taken the front
  finishes or reports the failure itself, as the Perl server would.
- `NATIVE_SEED=false` in the container's environment leaves the seeds to the Perl server. The
  operator does not set it.

`hack/agent/seed.sh` runs the front with the Perl server behind it in the official images. It
asks each for a live, an offline and a replica seed with the replication init's own client
(`fetch-seed.pl`), opens every copy as a database and counts its rows, and checks that the
database is unlocked and writable afterwards, that the puller is not left paused and that no
copy is left behind. All pass on Firebird 4.0.7, 5.0.4 and the 6 snapshot, and the log shows
the front made its copies itself.

## Step 5, first part (v0.160.0): the fence, nbackup, synchronous replication

Five of the requests that change what an instance does. The promotion is kept apart: it is the
next part.

| Request | What it does |
|---|---|
| `FENCE [<reason>]` | the Lease holder's fence: the marker, then the full shutdown |
| `REJOIN` | lifts it: the database online, the marker removed |
| `NBACKUP <level> <file>` | an nbackup into the data directory; on a replica the puller is paused, everything received applied, and the control file written next to the backup |
| `SYNC none\|<hosts>` | the primary's synchronous replicas (`sync.conf`) |
| `STANDBY on`, `STANDBY off <segment>` | a replica becomes the synchronous standby, and an asynchronous replica again after that segment |

- **The services, without fbsvcmgr.** The full shutdown (forced at once), the online and the
  nbackup go to the local server's services over the agent's own attachments, one per call.
  The crate's own shutdown call asks for another mode, so the two property calls are built by
  hand, as the spike found.
- **A fence never depends on the agent's client alone.** When the server refuses a call at once
  (or cannot be reached), the front undoes what it did (the marker, the pause, the lock) and
  passes the request to the Perl server, which runs `fbsvcmgr`. When a call gets no answer
  within `LOCAL_COMMAND_TIMEOUT_SECONDS`, the server answers nobody: the front reports the
  failure as the Perl server would, without a second wait.
- **The same order.** The marker before the shutdown, so that a restarted sidecar never takes a
  fenced database for an online one; the pause flag before anything else on a replica; the
  lock shared with the seeds and the promotion.
- `NATIVE_ROLE=false` in the container's environment leaves these to the Perl server. The
  operator does not set it.

`hack/agent/role.sh` runs the front with the Perl server behind it in the official images, with
`fbsvcmgr` wrapped so that every call is recorded. The front fences and rejoins, takes level 0
and level 1 nbackups of a primary and one of a replica with its control file, without a single
call; the same requests to the Perl server need one each. The backups restore with their rows.
All pass on Firebird 4.0.7, 5.0.4 and the 6 snapshot.

## Step 5, second part (v0.161.0): the in-place promotion

PROMOTE makes a replica the primary without a restart, for a switchover or a failover. It is
the request with the most to lose, so its sequence is the Perl server's step for step:

1. The lock shared with the seeds and the nbackup. The replica mode is read; a database that
   is no replica any more was promoted already (a repeated request) and says so.
2. The puller pauses, and everything received is applied. The promotion point is the control
   file's segment, the last one a synchronous standby saw, or the old primary's last archived
   segment when that is further: then the skipped segments are recorded as the lineage.
3. Full shutdown, tried a few times while the server is busy.
4. The header's replication sequence is written once the server has closed the file: the
   agent takes the lock the server holds on a database it has open, and keeps it until the
   database goes online again (ISSUES.md, issue 10).
5. The journal floor is recorded, the replica's journal and archive are cleared, and the
   database file is copied for the bootstrap seed, all while nothing has it open.
6. Online. The sequence is read back through the server; when the server kept an older one,
   the round from 3 is repeated, the database still a replica.
7. Replica mode none, publication, and the sequence checked once more.
8. Complete: the promoted flag, the lineage, the replica's state removed, the reply
   `OK <segment> <rounds>`. Then the bootstrap seed copy is prepared.

A failure at any step restores the replica (online, read-only replica again, the puller no
longer paused), so the operator can still promote it offline with a restart.

- **The agent's own attachments** carry everything that goes through the server: the services
  for the shutdown, the online and the replica mode (the last one with a hand-built parameter
  block, as the spike found), SQL for the replica mode's value, the sequence and the
  publication.
- **The header page is written by the agent.** `set-repl-seq.pl` is ported with its checks; the
  unit test writes the same bytes.
- **Two tools are still run**, as the Perl server runs them: `gfix` and `isql` on the bootstrap
  seed copy. That file has no server, and only the embedded engine opens such a file; a client
  of the server cannot. It is after the reply and not part of the promotion's outcome.
- **When the local server does not answer the agent** before anything was done (the replica
  mode), the request is passed to the Perl server.
- `NATIVE_PROMOTE=false` in the container's environment leaves it to the Perl server. The
  operator does not set it.

`hack/agent/promote.sh` builds a replica with a journal behind it in the official images and
promotes it twice from the same start, by the front and by the Perl server alone. First a
promotion made to fail after the full shutdown: both restore the replica. Then the promotion:
both reply `OK 7 1` and leave the same behind (the sequence, online and no replica, the journal
continuing at segment 8, the lineage, the bootstrap seed opening with its rows, the replica's
state gone); a repeated request says it is promoted already. The image's tools are wrapped: the
front runs no `fbsvcmgr`, and three tool calls in all, on the seed copy; the Perl server runs
them throughout. All pass on Firebird 4.0.7, 5.0.4 and the 6 snapshot.

**Every request is the front's now.** What the Perl server still did behind it: the pruning
of the archive, the recovery-point sampler and the isolation check it starts, and the refusals
(the files-only mode, unknown requests).

## Step 5, the background work (v0.162.0): pruning and recovery points

Two things the segment server does beside answering requests are threads of the agent now.

- **The pruning of the journal archive**, at the start and then every minute, with the Perl
  server's rules: a segment goes at the retention age unless a replica has not applied it yet
  (the floor the operator measures), and then at the maximum age whatever the replicas need;
  with `PRUNE_APPLIED`, what every replica applied goes at once, and with an archive upload
  only what was uploaded too; without replicas the segments after the offline bootstrap seed
  are kept; recovery points of segments long gone are removed.
- **The recovery-point sampler**, every second on the primary, with `RECOVERY_POINTS` and a
  journal directory: each new length of a segment still being written is appended to
  `points/<segment>`, which point-in-time recovery cuts a segment at.
- **Each is done once.** The front starts the Perl server with its own switched off, through
  the environment that server already reads: retention ages no file reaches, `PRUNE_APPLIED`
  and `RECOVERY_POINTS` false. No script changed for it, so no instance restarts.
- `NATIVE_BACKGROUND=false` in the container's environment leaves both to the Perl server. The
  operator does not set it.

`tests/segment-server-front.test.ts` gives the Perl server alone and the front the same archive
(segments of ten days, two days and an hour, a floor) and the same journal: the same segments
are left, in the plain and in the early mode, and the same recovery points written as the
segment grows. It also reads the environment of the Perl server behind the front.

## Step 5, the isolation check (v0.163.0)

The check that lets a primary fence itself, with automatic failover, is a thread of the agent.
Its rules are `isolation-check.pl`'s:

- Every few seconds, while the instance is the primary, it looks for the Kubernetes API server
  or the segment server of another instance. When neither has been reachable for the
  isolation timeout, it writes the marker and puts the database into full shutdown.
- A primary that neither the operator nor any replica has reached for the contact timeout,
  while the headless Service lists other instances, fences itself too: it is on the wrong
  side of a partition although it reaches the API server.
- When cluster DNS does not answer within its limit, the check goes by the peers of the last
  answer, the addresses the operator publishes and the operator's list of ready replicas, and
  fences a primary nothing reaches only when none of the known peers answers either. "No such
  name" is an answer: no peers.
- A fenced database is left alone until it is online again; then the marker is removed.

What is the agent's own:

- **The local server** is asked over the agent's service attachments (the state, the full
  shutdown). When that is refused at once, `fbsvcmgr` is run under `timeout`, as the Perl check
  runs it: the fence does not depend on one client.
- **The lookup** calls the resolver directly, for its error code, in a thread with the time
  limit.
- **One check.** The Perl server is started with `ISOLATION_TIMEOUT_SECONDS=0`, its own switch.
  A check that ends unexpectedly is started again, as the Perl server restarts its own.
- `fb-agent isolation-check` is the same check as a command, with the environment of
  `isolation-check.pl`.

`tests/isolation-check.test.ts` runs its eighteen scenarios against both implementations, with
the same fake `fbsvcmgr`. `tests/segment-server-front.test.ts` has the front fence a primary
that reaches nothing: one full shutdown, and the fence in the front's own answers.
`hack/agent/role.sh` runs the check against Firebird 4.0.7, 5.0.4 and the 6 snapshot: an
isolated primary fences itself, a fenced one is left alone, the fence is forgotten once the
database is online, and `fbsvcmgr` is not called.

**Steps 1 to 5 are done.** The Perl server behind the front answers only what the front passes
on: refusals (the files-only mode, unknown requests, arguments it refuses in its own words), and
the requests for which the local server gave the agent no answer.

## Step 6, first part (v0.164.0): the segment TLS proxy

*(Removed in v0.171.0: every client does its TLS itself, see step 6's second part.)*

With `spec.segmentTLS`, a proxy runs beside every instance and in every Job that talks to one:
it accepts mutual TLS on the segment port for the segment server behind it, and relays the
pod's clients to the other instances. It was a Node process from the operator image
(`segment-tls.js`). On clusters with the annotation the same sidecar runs `fb-agent segment-tls`
from the same image.

- **The same proxy.** The same environment (`SERVER_LISTEN`, `SERVER_TARGET`, `CLIENT_LISTEN`,
  the certificate and peers directories), the `CONNECT <host> <port>` line of the clients,
  TLS 1.3 only, a peer authenticated by a valid chain to the cluster's CA and no host name
  check, plain text only to the instances and only until the time the operator publishes
  during a switch, never as a fallback from a failed handshake.
- **rustls, with the ring provider.** ring has C and assembly parts; the image build and the CI
  compile them with clang for the static musl targets. The alternative, a provider in pure
  Rust, is not ready for this use.
- **The segment server is reached after the handshake**, so a peer of another cluster cannot
  open a connection to it. The first version of this port connected before, and the
  comparison with the Node proxy found it.
- **One thread per connection, neither direction waiting for the other**: both sockets are
  polled, so a large upload goes on while a reply is being sent.
- **The files are read again**: the peers every five seconds, the certificates when their
  file changed. On SIGTERM the proxy goes on until the pod's Firebird server has stopped.
- **Memory**: 2 MB, where the Node proxy uses 64 MB, in every instance pod and Job. The
  sidecar's request goes from 32Mi to 8Mi, and its startup probe no longer starts Node.

The instances of a cluster restart one by one when it is switched to the agent, so a Rust
proxy must work with a Node one in both roles. `tests/segment-tls-conformance.test.ts` runs
its scenarios for each of the four pairs: a request relayed without the CONNECT line, uploads
and downloads of megabytes, another cluster's client and another cluster's server refused,
plain text accepted during a switch and refused after, the instances listed as plain, a
malformed first line. For the Rust proxy alone: renewed certificates and a changed peers file
taken up without a restart, and stopping with the Firebird server.

What this part does not do: the proxy is still a container of its own and a hop. The Perl
clients of a pod (the replication init's seeding, the Jobs) need it, so it stays until they
are ported; the agent's own server and puller can do their TLS themselves before that.

## Step 6, second part (v0.165.0): TLS end to end, without the hop

With segment TLS a journal segment went through two proxies: the puller's, which encrypted
it, and the segment server's, which decrypted it. On clusters with the annotation the agent's
own processes now do that themselves.

```
before:  puller ─► proxy ═══ TLS ═══► proxy ─► front
now:     puller ═════════ TLS ═════════════► front
```

- **The front accepts mutual TLS itself** on the segment port (`SEGMENT_TLS_LISTEN`), with the
  certificates mounted into its container. A request is read, answered and ended over the TLS
  session by the same code that serves a plain connection; a request the Perl server answers
  is relayed between the session and that server.
- **The puller connects over TLS itself** when its container has the certificates
  (`SEGMENT_TLS_DIR`) and segment TLS is on. So does `fb-agent request`.
- **The proxy's rules.** TLS 1.3, a chain to the cluster's CA and no host name check; plain
  text only to the instances the operator lists and only until the time it publishes, told
  apart by the first byte on the server side; never a fallback from a failed handshake;
  renewed certificates taken up when the file changed.
- **The proxy stays, smaller.** The pod's Perl clients (the replication init's seeding, the
  Lease holder) and the Jobs still go through it, so the sidecar keeps its client side. It no
  longer has the segment port.
- **A plain listener on localhost stays** for the pod's own clients, where the front listened
  behind the proxy.

Measured on a 1 GB segment fetched over TLS, three times each way: 1.4 s through the two
proxies and 1.3 s end to end, so the time is the same; the two proxies spent 2.3 s of CPU that
is no longer spent, and the front's own went from 0.4 s to 0.65 s for the encryption (the
puller's decryption comes on top, where the proxy's was).

`tests/segment-server-front.test.ts` checks, over TLS: the replies of the plain port (the
front's own and the Perl server's behind it, downloads, an upload); another cluster's client
and plain text refused; plain text accepted while the operator allows it. And for the puller:
it fetches and waits over TLS from the front; from a primary still behind the Node proxy,
since the instances restart one by one; in plain text from an instance listed as plain; and
nothing with another cluster's certificates.

## Step 7 (v0.166.0): without the Perl server

`fb-agent segment-server`, without a command after it, starts no Perl server. The operator
runs it that way in the segment server container and the backup file container of clusters
with the annotation. With `-- perl segment-server.pl` it is the front of the steps above,
which the tests still use to compare.

By step 5 every request had its answer in the agent. Three things were still the Perl
server's, and are now the agent's:

- **The refusals.** A request the agent does not have, or an argument it does not accept, was
  passed on so that the Perl server would say so. The agent says it: `ERR bad request`,
  `ERR not available without replication` for the backup file server, and for the backup
  files the system's words (`ERR remove x.nbk: Is a directory`).
- **The tools as a second way to the database.** Where the Firebird server refused the agent's
  own attachment, the request went to the Perl server, which ran `fbsvcmgr`, `isql` or `gfix`.
  The agent runs them itself, under the same limits: `fbsvcmgr` for the state, the full
  shutdown, the online and an nbackup; `isql` for a value and for the backup lock; `gfix` for
  the replica mode. An attachment that timed out is not tried again with a tool: the server is
  answering nobody. When the tool fails too the reply is the Perl server's
  (`ERR cannot read the state of <database>`, `ERR cannot shut <database> down`,
  `ERR cannot bring <database> online`, `ERR nbackup failed`, `ERR cannot read the engine
  version`, `ERR cannot read the replica mode`).
- **Stopping.** After SIGTERM the server keeps answering until the pod's Firebird server has
  stopped, then exits, as the Perl server did and the front did through it.

One reply differs on purpose. For a seed, the Perl server took a replication sequence it
could not read as 0, and could then serve an offline bootstrap seed that the archive no longer
continues. The agent refuses the seed when neither it nor `isql` gets an answer:
`ERR no answer from the local server`.

The Perl process was about 9 MB in each instance pod.

Checked three ways:

- `tests/segment-server-front.test.ts` runs every case twice: the agent with the Perl server
  behind it, and the agent alone, each against the Perl server alone.
- `hack/agent/alone.sh` runs three servers on one real database (Firebird 4, 5 and the 6
  snapshot): one reaches Firebird itself and must run no tool; one is given a port nothing
  listens on for its own attachments and must get the same answers through the tools, which
  are recorded; one has neither and must refuse, leaving nothing changed.
- The kind CI runs the replicated cluster this way, with segment TLS, and checks that no
  `segment-server.pl` runs in an instance pod.

The scripts stay in the ConfigMap. Removing the annotation takes a cluster back to them, and
the pod's other Perl programs (the replication init, the Lease holder, the metrics exporter,
the Jobs) are not ported.

Also open, and independent of the order above:

- The Perl puller could learn WAIT too. It is a few lines, but it restarts every cluster for a
  gain the agent already gives; it waits for a release that changes the scripts anyway.
- An atomic archive command (copy to a temporary name, then rename) would remove the incomplete
  window at its source. It changes `replication.conf`, which restarts the instances; the check
  on the header covers it meanwhile.
- The remaining lag is the archive timeout. Shipping the active segment's blocks as they are
  written would remove that too, but it is no longer journal *archiving*: it needs its own
  design, with Firebird's rules for partial segments.

## Risks

- **Two places verify a request.** A difference between the Rust and the Perl verification would
  show as a request accepted by the front and refused behind it. The conformance suite gives
  both the same refused lines.
- **The front is one more process in the path** of the forwarded requests. They cost one local
  connection more; the long ones (seeds, backup files) are copied through it. That goes away as
  the commands move.
- **A stuck front would hide a healthy Perl server.** The front has no state beyond the nonces
  and a cache of the newest segment, and each connection has its own thread.
