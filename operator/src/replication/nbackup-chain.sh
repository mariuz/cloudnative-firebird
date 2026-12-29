# Restore drill of an nbackup series, fetch container: the newest file of the series and the files
# it builds on, into $W/chain/<level>.nbk, their names from level 0 up in $W/chain/names.
#
# The base of a level N file is not simply the newest earlier level N-1: nbackup takes it from the
# backup history in the database it ran on, which after a failover, or on a replica, is another
# instance's. So the base is found by its GUID. An nbackup file of level 1 or 2 starts with "NBAK",
# a version and a level (2 bytes each), its own GUID (at 8) and its base's (at 24); a level 0 is a
# database file, whose header has the backup's GUID (gstat -h). Candidates are tried the cluster's
# own first (SERIES_KNOWN, FILES_KNOWN), then newest first; none taken after the file built on it.
# One whose GUID cannot be read is taken as it is: nbackup -R refuses files that do not belong
# together.
#
# Run after definitions of list_backups (the names, one per line) and get_backup <name> <file>.
# Environment: SERIES, LEVEL, WHERE (for messages); for LEVEL 1 and 2 SERIES_KNOWN (space-separated
# series) and FILES_KNOWN (on-demand files, their names carry no time: <name>@<YYYYMMDDTHHMMSSZ>).
W=${WORK_DIR:-/work}
LOG=${TERMINATION_LOG:-/dev/termination-log}
MAX_CANDIDATES=10
f=-
fail() {
  printf 'failed %s %s' "$f" "$1" > "$LOG"
  echo "restore drill: $f $1"
  exit 1
}
fetch() { # <name> <file>
  get_backup "$1" "$2" || fail "cannot be drilled: $1 cannot be fetched from $WHERE"
  echo "restore drill: fetched $1 ($(stat -c %s "$2") bytes)"
}
# 16 bytes at an offset of an nbackup file, as Firebird prints a GUID; nothing for another file
file_guid() { # <file> <offset>
  [ "$(od -An -tx1 -N4 "$1" | tr -d ' \n')" = 4e42414b ] || return 0
  od -An -v -tx1 -j "$2" -N16 "$1" | tr -d '\n' | tr a-f A-F | awk 'NF == 16 {
    printf "{%s%s%s%s-%s%s-%s%s-%s%s-%s%s%s%s%s%s}", $4, $3, $2, $1, $6, $5, $8, $7, $9, $10, $11, $12, $13, $14, $15, $16 }'
}
own_guid() { # <file> <level>
  if [ "$2" -gt 0 ]; then
    file_guid "$1" 8
  else
    gstat -h "$1" 2>/dev/null | sed -n 's/^[[:space:]]*Database backup GUID:[[:space:]]*\({[0-9A-F-]*}\).*/\1/p'
  fi
}
# "<rank> <time> <name>" of the level $1 files not taken after $2, the best candidate first
candidates() {
  awk -v level="$1" -v before="$2" -v series="$SERIES_KNOWN" -v files="$FILES_KNOWN" '
    BEGIN {
      n = split(series, a, " "); for (i = 1; i <= n; i++) own[a[i]] = 1
      n = split(files, a, " "); for (i = 1; i <= n; i++) { split(a[i], b, "@"); taken[b[1]] = b[2] }
      prefix = "nbackup-l" level "-"
    }
    index($0, prefix) == 1 && /^[A-Za-z0-9._-]+[.]nbk$/ {
      s = substr($0, length(prefix) + 1); sub(/[.]nbk$/, "", s)
      time = "0"; rank = 1
      if ($0 in taken) { time = taken[$0]; rank = 0 }
      else if (s ~ /-[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]T[0-9][0-9][0-9][0-9][0-9][0-9]Z$/) {
        time = substr(s, length(s) - 15); if (substr(s, 1, length(s) - 17) in own) rank = 0
      }
      if (before == "" || time <= before) print rank, time, $0
    }' "$W/all" | sort -k1,1n -k2,2r | head -n "$MAX_CANDIDATES"
}

mkdir -p "$W/chain"
list_backups > "$W/all" || fail "cannot list $WHERE"
newest=$(awk -v prefix="nbackup-l$LEVEL-$SERIES-" 'index($0, prefix) == 1 {
  if (substr($0, length(prefix) + 1) ~ /^[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]T[0-9][0-9][0-9][0-9][0-9][0-9]Z[.]nbk$/) print }' "$W/all" | sort | tail -n 1)
[ -n "$newest" ] || fail "no level $LEVEL backup of $SERIES in $WHERE"
f=$newest
echo "$f" > "$W/.name"
fetch "$f" "$W/chain/$LEVEL.nbk"
names=""
level=$LEVEL
child=$f
before=${f%.nbk}
before=${before##*-}
while [ "$level" -gt 0 ]; do
  base=$((level - 1))
  want=$(file_guid "$W/chain/$level.nbk" 24)
  candidates "$base" "$before" > "$W/candidates"
  found=""
  tried=0
  while read -r _ time name; do
    tried=$((tried + 1))
    fetch "$name" "$W/chain/$base.nbk" < /dev/null
    have=$(own_guid "$W/chain/$base.nbk" "$base" < /dev/null)
    if [ -z "$want" ] || [ -z "$have" ]; then
      echo "restore drill: cannot compare the backup GUIDs of $child and $name; restoring with it"
    elif [ "$want" != "$have" ]; then
      echo "restore drill: $child was not taken on $name"
      rm -f "$W/chain/$base.nbk"
      continue
    fi
    found=$name
    break
  done < "$W/candidates"
  [ -n "$found" ] || fail "its level $base base${want:+ $want} is not in $WHERE ($tried file(s) compared)"
  [ "$time" = 0 ] || before=$time
  names="$found${names:+,$names}"
  child=$found
  level=$base
done
echo "$names" > "$W/chain/names"
echo "restore drill: $f${names:+ on $names}"
