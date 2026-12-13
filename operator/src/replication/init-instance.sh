#!/bin/sh
# Replication init container for every instance.
#
# Primary, first start: create the database offline (no server running, nothing attached) and
#   run bootstrap.initSql, or take the database restored or cloned by the bootstrap init
#   container ($DATA_DIR/.bootstrap.fdb); enable publication, and keep a plain file copy as the
#   offline bootstrap seed for the first replicas. No nbackup lock is taken on the primary.
# Replica, empty volume: fetch a seed copy (from a ready replica first, then from the primary),
#   turn it into a read-only replica and write its replica control file.
# Existing database: nothing to do, unless replication was enabled on an existing cluster: the
#   primary then enables publication and writes the bootstrap seed offline, and other instances
#   keep their own database aside and are seeded as replicas. The primary also refreshes its
#   bootstrap seed when it is missing or stale (the segments after it are no longer archived).
#
# Seeds avoid locking the primary: see ISSUES.md, issue 2.
#
# A declarative database (DECLARATIVE=true, run by init-databases.sh with that database's own
# paths, and SEGMENT_DATABASE for its helpers' requests): the primary does not create it (its
# FirebirdDatabase does), and a replica gives up after SEED_ATTEMPTS rounds of its seed sources
# (6): the instance starts without it rather than wait.
set -eu
echo "replication init with the helpers of $("$FB_AGENT" version)"
# files for the server: chown as root; as the firebird user (runAsFirebirdUser) they are its own
own() { [ "$(id -u)" -ne 0 ] || chown "$@"; }
mkdir -p "$JOURNAL_DIR" "$ARCHIVE_DIR" "$SOURCE_DIR"
own firebird:firebird "$JOURNAL_DIR" "$ARCHIVE_DIR" "$SOURCE_DIR"
primary=$(cat "$PRIMARY_FILE" 2>/dev/null || true)
# a promotion in place (the segment server's PROMOTE) only stands for the ConfigMap until a restart
rm -f "$REPLICATION_DIR/promoted"

# Replica cluster (spec.replica): across a failover in the source, the archive follower asked for
# this restart once it had applied the promoted replica's segment P; the replica continues after
# the archive's segment U (the lost primary's segments P+1..U are not in the new lineage), with
# the transactions still open at P rolled back by the restart (archive-follower.sh).
if [ -f "$REPLICATION_DIR/reposition" ]; then
  u=$(cat "$REPLICATION_DIR/reposition")
  ctl=$(find "$SOURCE_DIR" -maxdepth 1 -name '{*}' | head -n 1)
  case "$u" in
    ''|*[!0-9]*) echo "ignoring an invalid reposition request: $u" ;;
    *)
      if [ -n "$ctl" ]; then
        "$FB_AGENT" reposition "$u" "$ctl"
        find "$SOURCE_DIR" -maxdepth 1 -name '*.journal-*' -exec rm -f {} +
        echo "$u" >> "$REPLICATION_DIR/repositioned"
        own firebird:firebird "$REPLICATION_DIR/repositioned"
      fi
      ;;
  esac
  rm -f "$REPLICATION_DIR/reposition"
fi

# gstat omits "Replication sequence" while it is 0 (e.g. a database created offline)
seq_of() { s=$(gstat -h "$1" | sed -n 's/^[[:space:]]*Replication sequence:[[:space:]]*\([0-9]*\).*/\1/p'); echo "${s:-0}"; }
field() { echo "$header" | sed -n "s/^[[:space:]]*$1:*[[:space:]]*\\([0-9{][0-9A-F{}-]*\\).*/\\1/p"; }
# token of an operator directive ("<pod> <token>" lines) for this pod, if not applied yet
pending() { t=$(awk -v p="$POD_NAME" '$1 == p { print $2 }' "$1" 2>/dev/null || true); [ -n "$t" ] && [ "$(cat "$2" 2>/dev/null || true)" != "$t" ] && echo "$t" || true; }
wipe_replication_state() {
  find "$SOURCE_DIR" "$JOURNAL_DIR" "$ARCHIVE_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
  rm -f "$STATE_FILE" "$REPLICATION_DIR/sync-standby" "$REPLICATION_DIR/sync-seen" "$REPLICATION_DIR/journal-floor"
}
# offline copy of a database nothing has attached: a consistent bootstrap seed for new replicas.
# Its replication sequence is recorded next to it (the segment server keeps the segments after it).
write_seed() {
  cp "$1" "$REPLICATION_DIR/bootstrap-seed.fdb.tmp"
  seq_of "$1" > "$REPLICATION_DIR/bootstrap-seed.seq.tmp"
  mv "$REPLICATION_DIR/bootstrap-seed.fdb.tmp" "$REPLICATION_DIR/bootstrap-seed.fdb"
  mv "$REPLICATION_DIR/bootstrap-seed.seq.tmp" "$REPLICATION_DIR/bootstrap-seed.seq"
}
# whether a journal segment at or after sequence $1 is still in use: after an unclean stop the server
# goes on appending to it, so a copy taken now would miss changes journaled under that sequence
# (a clean stop archives it and marks it free; state 0 in the segment header)
segment_in_use() {
  for f in "$JOURNAL_DIR"/*.journal-*; do
    [ -f "$f" ] || continue
    state=$(od -An -tu2 -j14 -N2 "$f" | tr -d ' ')
    segment=$(od -An -tu8 -j32 -N8 "$f" | tr -d ' ')
    if [ "$state" != 0 ] && [ "${segment:-0}" -ge "$1" ]; then return 0; fi
  done
  return 1
}
# lowest sequence among the archived segments (empty if none)
first_archived() {
  find "$ARCHIVE_DIR" -maxdepth 1 -name '*.journal-*' 2>/dev/null |
    sed -n 's/.*\.journal-0*\([0-9][0-9]*\)$/\1/p' | sort -n | head -n 1
}

# Planned switchover (targetPrimary annotation). The operator stops writes on the old primary,
# waits until every ready replica has applied its last segment, then restarts the target with a
# "promote" and the old primary with a "demote" directive. Both are applied offline to a work copy
# (not journaled), can be resumed after a crash, and are recorded once complete.
sw="$DATA_DIR/.switchover.fdb"
promote_token=$(pending "${PROMOTE_FILE:-/dev/null}" "$REPLICATION_DIR/.promoted")
if [ -n "$promote_token" ] && [ ! -f "$sw" ] && [ -f "$DATABASE_PATH" ] && ! gstat -h "$DATABASE_PATH" | grep -q 'Attributes.*replica'; then
  # promoted in place already (the segment server's PROMOTE): its journal continues where it is
  echo "already promoted (in place); the journal continues after segment $(seq_of "$DATABASE_PATH")"
  echo "$promote_token" > "$REPLICATION_DIR/.promoted"
fi
promote_token=$(pending "${PROMOTE_FILE:-/dev/null}" "$REPLICATION_DIR/.promoted")
if [ -n "$promote_token" ] && { [ -f "$DATABASE_PATH" ] || [ -f "$sw" ]; }; then
  # the journal continues after the last segment this replica applied (its control file position)
  if [ ! -f "$REPLICATION_DIR/.promote-seq" ]; then
    ctl=$(find "$SOURCE_DIR" -maxdepth 1 -name '{*}' | head -n 1)
    seq=0
    if [ -n "$ctl" ]; then seq=$(od -An -tu8 -j16 -N8 "$ctl" | tr -d ' '); fi
    # a synchronous standby has every change up to the last segment archived on the old primary
    seen=$(cat "$REPLICATION_DIR/sync-seen" 2>/dev/null || true)
    if [ -f "$REPLICATION_DIR/sync-standby" ] && [ -n "$seen" ] && [ "$seen" -gt "$seq" ]; then seq=$seen; fi
    # its timeline (fb-agent timeline.rs) branches after the last segment it has, whatever the
    # archive holds: a replica that applied the lost primary's later segments diverged from it
    echo "$POD_NAME-$(date +%s) $seq" > "$REPLICATION_DIR/.promote-timeline"
    # and after every segment the journal archive may hold (the directive's third field): Firebird 4
    # and 5 segment names carry no GUID, so a lower sequence would reuse names of the old primary's
    # uploaded segments
    # (the cluster database's: a declarative database's segments are not uploaded, so its own
    # position is where its journal continues)
    archived=""
    [ "${DECLARATIVE:-}" = true ] || archived=$(awk -v p="$POD_NAME" '$1 == p { print $3 }' "${PROMOTE_FILE:-/dev/null}" 2>/dev/null || true)
    case "$archived" in
      ''|*[!0-9]*) ;;
      *) if [ "$archived" -gt "$seq" ]; then
           echo "the journal archive holds segments up to $archived (this replica applied up to $seq)"
           # recorded for point-in-time recovery: segments $seq+1..$archived of the archive are
           # the lost primary's, not in this lineage (segment server LINEAGE, pitr-restore.sh)
           echo "$seq $archived" > "$REPLICATION_DIR/.promote-lineage"
           seq=$archived
         fi ;;
    esac
    echo "$seq" > "$REPLICATION_DIR/.promote-seq"
  fi
  seq=$(cat "$REPLICATION_DIR/.promote-seq")
  echo "promoting this replica to primary; its journal continues after segment $seq"
  if [ -f "$DATABASE_PATH" ]; then mv "$DATABASE_PATH" "$sw"; fi
  # an in-place promotion (the segment server's PROMOTE) cut short may have left it in full shutdown
  gfix -online "$sw" 2>/dev/null || true
  "$FB_AGENT" set-repl-seq "$sw" "$seq"
  gfix -replica none "$sw"
  isql -q -i "$SCRIPT_DIR/enable-publication.sql" "$sw"
  wipe_replication_state
  write_seed "$sw"
  echo "$seq" > "$REPLICATION_DIR/journal-floor"
  if [ -f "$REPLICATION_DIR/.promote-timeline" ]; then
    # shellcheck disable=SC2046 # "<id> <branch>": two arguments
    "$FB_AGENT" timeline-promoted "$REPLICATION_DIR" $(cat "$REPLICATION_DIR/.promote-timeline")
    own firebird:firebird "$REPLICATION_DIR/timeline"
  fi
  own -R firebird:firebird "$DATA_DIR"
  mv "$sw" "$DATABASE_PATH"
  if [ -f "$REPLICATION_DIR/.promote-lineage" ]; then
    switch=$(cat "$REPLICATION_DIR/.promote-lineage")
    grep -qxF "$switch" "$REPLICATION_DIR/lineage" 2>/dev/null || echo "$switch" >> "$REPLICATION_DIR/lineage"
    own firebird:firebird "$REPLICATION_DIR/lineage"
  fi
  echo "$promote_token" > "$REPLICATION_DIR/.promoted"
  rm -f "$REPLICATION_DIR/.promote-seq" "$REPLICATION_DIR/.promote-lineage" "$REPLICATION_DIR/.promote-timeline"
  echo "promoted to primary"
fi
demote_token=$(pending "${DEMOTE_FILE:-/dev/null}" "$REPLICATION_DIR/.demoted")
if [ -n "$demote_token" ] && { [ -f "$DATABASE_PATH" ] || [ -f "$sw" ]; }; then
  echo "demoting the former primary to a read-only replica"
  if [ -f "$DATABASE_PATH" ]; then mv "$DATABASE_PATH" "$sw"; fi
  # the switchover shut it down to stop writes
  gfix -online "$sw" 2>/dev/null || true
  echo "ALTER DATABASE DISABLE PUBLICATION; COMMIT;" | isql -q "$sw"
  gfix -replica read_only "$sw"
  wipe_replication_state
  rm -f "$REPLICATION_DIR/bootstrap-seed.fdb" "$REPLICATION_DIR/bootstrap-seed.seq"
  # its own last segment is where the new primary's journal continues
  seq=$(seq_of "$sw")
  guid=$(gstat -h "$sw" | sed -n 's/^[[:space:]]*Database GUID:[[:space:]]*\({[0-9A-F-]*}\).*/\1/p')
  "$FB_AGENT" replica-control none "$seq" "$seq" "$SOURCE_DIR/.control.tmp"
  mv "$SOURCE_DIR/.control.tmp" "$SOURCE_DIR/$guid"
  own -R firebird:firebird "$DATA_DIR"
  mv "$sw" "$DATABASE_PATH"
  echo "$demote_token" > "$REPLICATION_DIR/.demoted"
  echo "demoted to replica after segment $seq"
fi

# Re-seed request (reseed pod annotation): the operator lists "<pod> <token>" in RESEED_FILE and
# deletes the pod. A replica discards its database and replication state (not its security
# database) and is seeded again; the token is recorded only after a complete seed, so an
# interrupted attempt starts over. The primary never discards its database.
reseed_token=$(awk -v p="$POD_NAME" '$1 == p { print $2 }' "${RESEED_FILE:-/dev/null}" 2>/dev/null || true)
if [ -n "$reseed_token" ] && [ "$(cat "$REPLICATION_DIR/.reseeded" 2>/dev/null || true)" != "$reseed_token" ]; then
  case "$primary" in
    ""|"$POD_NAME"|"$POD_NAME".*)
      echo "ignoring the re-seed request: this instance is the primary"
      reseed_token=""
      ;;
    *)
      echo "re-seed requested: discarding the database and replication state"
      rm -f "$DATABASE_PATH" "$STATE_FILE" "$REPLICATION_DIR/sync-standby" "$REPLICATION_DIR/sync-seen" "$REPLICATION_DIR/journal-floor"
      find "$SOURCE_DIR" "$JOURNAL_DIR" "$ARCHIVE_DIR" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
      ;;
  esac
else
  reseed_token=""
fi

is_primary() { case "$primary" in ""|"$POD_NAME"|"$POD_NAME".*) return 0 ;; *) return 1 ;; esac; }

# Synchronous replication: replication.conf includes sync.conf, where the primary's segment server
# writes the sync_replica entry (SYNC). Only the primary replicates synchronously: a former primary
# must not keep sending its changes to the standby.
if ! is_primary || [ ! -f "$REPLICATION_DIR/sync.conf" ]; then : > "$REPLICATION_DIR/sync.conf"; fi
own firebird:firebird "$REPLICATION_DIR/sync.conf"

# Replication enabled on an existing cluster: the databases were created without it.
is_replica_db() { gstat -h "$1" | grep -q '^[[:space:]]*Attributes.*replica'; }
en="$DATA_DIR/.enable-replication.fdb"
# resume an interrupted conversion before anything looks at DATABASE_PATH
if [ -f "$en" ] && [ ! -f "$DATABASE_PATH" ]; then mv "$en" "$DATABASE_PATH"; fi
if [ -f "$DATABASE_PATH" ] && is_primary && [ ! -f "$REPLICATION_DIR/bootstrap-seed.fdb" ] && ! is_replica_db "$DATABASE_PATH"; then
  # The primary keeps its data: publication is enabled offline on a work path (not journaled) and
  # a plain copy becomes the offline bootstrap seed, exactly as for a database created with
  # replication. Resumable: the database is only ever renamed.
  mv "$DATABASE_PATH" "$en"
  active=$(echo 'SET LIST ON; SELECT RDB$ACTIVE_FLAG AS A FROM RDB$PUBLICATIONS;' | isql -q "$en" | awk '$1 == "A" { print $2 }')
  if [ "$active" = 1 ]; then
    # already publishing, without a seed: written by the refresh below
    mv "$en" "$DATABASE_PATH"
  else
    echo "replication enabled on an existing database: enabling publication and writing the offline bootstrap seed"
    isql -q -i "$SCRIPT_DIR/enable-publication.sql" "$en"
    write_seed "$en"
    own -R firebird:firebird "$DATA_DIR"
    mv "$en" "$DATABASE_PATH"
    echo "existing primary database now publishes; offline bootstrap seed written"
    exit 0
  fi
fi
if [ -f "$DATABASE_PATH" ] && ! is_primary && ! is_replica_db "$DATABASE_PATH" &&
  [ -z "$(find "$SOURCE_DIR" -maxdepth 1 -name '{*}' 2>/dev/null)" ]; then
  # A database of its own on a non-primary instance (instances without replication are
  # independent): it cannot become a replica of the primary. It is kept aside, never deleted,
  # and the instance is seeded from the primary like a new replica.
  keep="$DATA_DIR/pre-replication-$(date -u +%Y%m%dT%H%M%SZ).fdb"
  echo "this instance's database is not a replica of $primary: keeping it as $keep and seeding a replica"
  mv "$DATABASE_PATH" "$keep"
  wipe_replication_state
fi

# The journal floor (journal-floor), written by both promotions: the segment the journal of the new
# primary continues after, which its replicas applied. A database header behind it would restart
# the journal below that (seen on Firebird 6 after an in-place promotion and a restart: segment 1
# after 62), and the replicas would skip every new segment as applied already. Here, where no server
# has the database open, the header is raised to it; the floor goes once the header reached it.
floor_file="$REPLICATION_DIR/journal-floor"
if [ -f "$floor_file" ] && [ -f "$DATABASE_PATH" ] && is_primary && ! is_replica_db "$DATABASE_PATH"; then
  floor=$(cat "$floor_file")
  current=$(seq_of "$DATABASE_PATH")
  case "$floor" in
    ''|*[!0-9]*) echo "ignoring an invalid journal floor: $floor"; rm -f "$floor_file" ;;
    *)
      if [ "$current" -lt "$floor" ]; then
        echo "replication sequence $current of the database is behind the journal floor $floor (what the replicas applied): raising it, so the journal continues after segment $floor"
        # segments archived since the promotion with a sequence up to the floor: the replicas skipped them
        skipped=$(find "$ARCHIVE_DIR" -maxdepth 1 -name '*.journal-*' 2>/dev/null |
          sed -n 's/.*\.journal-0*\([0-9][0-9]*\)$/\1/p' | awk -v f="$floor" '$1 <= f' | wc -l | tr -d ' ')
        if [ "$skipped" -gt 0 ]; then
          echo "$skipped segments were journaled below the floor since the promotion: the replicas skipped their changes, re-seed them (reseed annotation)"
        fi
        # and the journal's own segments up to the floor (after an unclean stop the server would
        # continue one still in use): their changes are in the database, the replicas skip them
        for f in "$JOURNAL_DIR"/*.journal-*; do
          [ -f "$f" ] || continue
          s=$(od -An -tu8 -j32 -N8 "$f" | tr -d ' ')
          if [ "${s:-0}" -le "$floor" ]; then rm -f "$f"; fi
        done
        "$FB_AGENT" set-repl-seq "$DATABASE_PATH" "$floor"
        own firebird:firebird "$DATABASE_PATH"
      else
        rm -f "$floor_file"
      fi ;;
  esac
fi

# The offline bootstrap seed serves new replicas while every segment after it is still archived.
# Once they are pruned (or when there is no seed), a fresh offline copy is taken here, where no
# server has the database open. After a clean stop the last segment is archived and the restarted
# server journals from the header sequence + 1 on, so the copy is a valid seed at that sequence.
# After an unclean stop the server continues the segment still in use: no refresh until the next
# clean restart.
if [ -f "$DATABASE_PATH" ] && is_primary && ! is_replica_db "$DATABASE_PATH"; then
  current=$(seq_of "$DATABASE_PATH")
  seed="$REPLICATION_DIR/bootstrap-seed.fdb"
  usable=no
  if [ -f "$seed" ]; then
    seed_seq=$(cat "$REPLICATION_DIR/bootstrap-seed.seq" 2>/dev/null || seq_of "$seed")
    first=$(first_archived)
    if [ "$current" -le "$seed_seq" ] || { [ -n "$first" ] && [ "$first" -le $((seed_seq + 1)) ]; }; then usable=yes; fi
  fi
  if [ "$usable" = no ] && segment_in_use "$current"; then
    echo "offline bootstrap seed not refreshed: journal segment $current is still in use (unclean stop); refreshed at the next clean restart"
  elif [ "$usable" = no ]; then
    write_seed "$DATABASE_PATH"
    own firebird:firebird "$REPLICATION_DIR/bootstrap-seed.fdb" "$REPLICATION_DIR/bootstrap-seed.seq"
    echo "offline bootstrap seed refreshed at replication sequence $current"
  fi
fi

if [ -f "$DATABASE_PATH" ]; then
  echo "database exists, nothing to initialise"
  exit 0
fi

# Everything happens on a work file that is moved into place only once it is complete, so a
# failed attempt is retried from scratch rather than treated as initialised. The work path is
# not the replication.conf database, so these offline steps are not journaled.
work="$DATA_DIR/.init.fdb"
rm -f "$work" "$work.ctl" "$work.kind"

case "$primary" in
  ""|"$POD_NAME"|"$POD_NAME".*)
    if [ "${DECLARATIVE:-}" = true ]; then
      echo "not created here: its FirebirdDatabase creates it on the primary"
      exit 0
    fi
    if [ -f "$DATA_DIR/.bootstrap.fdb" ]; then
      mv "$DATA_DIR/.bootstrap.fdb" "$work"
      origin="bootstrapped"
    else
      echo "CREATE DATABASE '$work'; COMMIT;" | isql -q
      origin="created"
    fi
    isql -q -i "$SCRIPT_DIR/enable-publication.sql" "$work"
    # bootstrap.initSql, then initSqlRefs (Secrets, then ConfigMaps): numbered files, run in order
    if [ "$origin" = created ]; then
      if [ -n "${INIT_SQL_DIR:-}" ] && [ -d "$INIT_SQL_DIR" ]; then
        for f in "$INIT_SQL_DIR"/*.sql; do
          [ -f "$f" ] || continue
          echo "running $(basename "$f")"
          isql -q -i "$f" "$work"
        done
      elif [ -f "$SCRIPT_DIR/init.sql" ]; then
        isql -q -i "$SCRIPT_DIR/init.sql" "$work"
      fi
    fi
    write_seed "$work"
    own -R firebird:firebird "$DATA_DIR"
    mv "$work" "$DATABASE_PATH"
    echo "$origin primary database and offline bootstrap seed"
    exit 0
    ;;
esac

# Synchronous replication: a primary still replicating to this instance would send its changes on
# top of a seed that also receives them from the journal. The operator detaches the standby
# before re-seeding it; a volume lost otherwise waits here until it does (re-seed annotation).
while :; do
  reply=$("$FB_AGENT" request "$primary" SYNCTO 2>/dev/null || true)
  case "$reply" in
    "OK "*) syncto=${reply#OK }; syncto=${syncto%% *} ;;
    *) syncto="" ;;
  esac
  case ",$syncto," in
    *",$POD_NAME,"*|*",$POD_NAME."*) echo "the primary still replicates to this instance synchronously; waiting for it to be detached (annotate the pod with reseed=true)"; sleep 10 ;;
    *) break ;;
  esac
done

# Replica: ready replicas first (a replica does not publish, so locking it is safe), then the
# primary (its offline bootstrap seed, or a live copy only when explicitly allowed).
rounds=0
until
  fetched=""
  for source in $(cat "$SEED_SOURCES_FILE" 2>/dev/null || true) "$primary"; do
    case "$source" in "$POD_NAME"|"$POD_NAME".*) continue ;; esac
    if "$FB_AGENT" fetch-seed "$source" "$work"; then fetched="$source"; break; fi
  done
  [ -n "$fetched" ]
do
  rounds=$((rounds + 1))
  if [ "${DECLARATIVE:-}" = true ] && [ "$rounds" -ge "${SEED_ATTEMPTS:-6}" ]; then
    rm -f "$work" "$work.ctl" "$work.kind"
    echo "no seed source has it yet: not seeded now (at the instance's next start)"
    exit 0
  fi
  echo "no seed source available yet; retrying"
  sleep "${SEED_RETRY_SECONDS:-10}"
done
kind=$(cat "$work.kind")

case "$kind" in
  replica)
    # a locked copy of a replica: already a read-only replica without publication
    nbackup -SEQ -F "$work"
    "$FB_AGENT" replica-control --adopt "$work.ctl" "$(seq_of "$work")" "$SOURCE_DIR/.control.tmp"
    ;;
  offline|live)
    [ "$kind" = live ] && nbackup -SEQ -F "$work"
    header=$(gstat -h "$work")
    seq=$(field "Replication sequence")
    seq=${seq:-0}
    guid=$(field "Database GUID")
    oat=$(field "Oldest active")
    next=$(field "Next transaction")
    if [ -z "$guid" ] || [ -z "$oat" ] || [ -z "$next" ]; then
      echo "cannot read the GUID or transaction counters from the seed copy" >&2
      exit 1
    fi
    candidates=""
    if [ "$kind" = live ]; then
      # Transactions not committed in the copy: open at lock time, or committed on the primary
      # with the commit journaled before the lock but the commit mark written after it
      # (ISSUES.md, issue 2).
      candidates=$(printf '%s\n' 'SET TERM ^;' \
        "EXECUTE BLOCK RETURNS (t BIGINT) AS BEGIN t = $oat; WHILE (t < $next) DO BEGIN
           IF (COALESCE(RDB\$GET_TRANSACTION_CN(t), 0) <= 0) THEN SUSPEND; t = t + 1; END END^" |
        isql -q "$work" | awk '$1 ~ /^[0-9]+$/ { print $1 }' | tr '\n' ' ')
    fi
    # a replica must not journal the changes it applies
    echo "ALTER DATABASE DISABLE PUBLICATION; COMMIT;" | isql -q "$work"
    gfix -replica read_only "$work"
    # shellcheck disable=SC2086 # candidates is a space-separated id list
    # live copies: transactions started at or after the copy's next transaction count as well
    next_opt=""
    [ "$kind" = live ] && next_opt="--next $next"
    # shellcheck disable=SC2086 # next_opt and candidates are space-separated words
    "$FB_AGENT" replica-control $next_opt "$primary" "$seq" "$(seq_of "$work")" "$SOURCE_DIR/.control.tmp" $candidates
    ;;
esac

# the control file is named after the database GUID (the primary's, inherited by every copy)
guid=$(gstat -h "$work" | sed -n 's/^[[:space:]]*Database GUID:[[:space:]]*\({[0-9A-F-]*}\).*/\1/p')
mv "$SOURCE_DIR/.control.tmp" "$SOURCE_DIR/$guid"
# a new seed is on the primary's timeline: the history of the database it replaces (and its
# divergence) goes, and the puller takes the primary's (fb-agent timeline.rs)
rm -f "$REPLICATION_DIR/timeline" "$REPLICATION_DIR/diverged"
own -R firebird:firebird "$DATA_DIR"
rm -f "$work.ctl" "$work.kind"
mv "$work" "$DATABASE_PATH"
if [ -n "$reseed_token" ]; then echo "$reseed_token" > "$REPLICATION_DIR/.reseeded"; fi
echo "seeded replica from $fetched ($kind seed)"
