# Prints the phase of the workload that a power loss cut. Used by run.sh.
#
#   awk -v loss=<ms> -f phase.awk <events> [<trace>]
#
# <events> is the events.txt of workload.sh: one line per event, the time in milliseconds since the
# epoch and the event. <trace> is the strace output of the `dfs ingest` sessions, if the loop traced
# them. `loss` is the moment of the power loss, in milliseconds since the epoch.
#
# The phases of `ingest` outside a session are `startup` (before the first session),
# `between-sessions` (after a session, until the next one or the end) and `finished`. Within a
# session, without a trace, the phase is `session`. With a trace, the syncs of the session divide
# it:
#
#   session-start   from the start of the process up to the WAL checkpoint
#   checkpoint      the WAL checkpoint at the start of the session: from the WAL sync before the
#                   first sync of the database file to the end of that sync
#   writing         the session writes data and metadata, including the commit that sets the
#                   "write session open" flag
#   record          a line of the overwrite record is synced while the session writes
#   store-sync      a store file is synced
#   high-water      a line of the overwrite record is synced after the store sync of a group
#   sync-to-commit  the rest of the time between the end of the store sync and the end of the
#                   commit: the commit is not yet durable, so the group is open
#   after-commit    after the commit of the last group, up to the end of the process
#
# The phases of `mount` are `startup`, `mount-start` (until the first burst), `burst`, `pause`,
# `unmount` and `finished`.

function kind(path) {
  if (path ~ /overwrite-record/) return "record"
  if (path ~ /-wal$/) return "wal"
  if (path ~ /\/meta\/repository\.sqlite3$/) return "db"
  if (path ~ /\/data\/[^\/]+\/[^\/]+\/[^\/]+$/) return "store"
  return "other"
}

# The path of the file descriptor in a line of `strace -y`, as in `fsync(4</path>)`.
function fd_path(line,    start, rest) {
  start = index(line, "<")
  rest = substr(line, start + 1)
  return substr(rest, 1, index(rest, ">") - 1)
}

# The duration at the end of a line of `strace -T`, as in `<0.005123>`, in seconds.
function duration(line,    m) {
  if (match(line, /<[0-9.]+>$/)) return substr(line, RSTART + 1, RLENGTH - 2) + 0
  return -1
}

FNR == NR && FILENAME == ARGV[1] {
  events++
  ev_time[events] = $1
  ev_name[events] = $2
  next
}

# The trace. Times are in seconds; they become milliseconds here.
$3 ~ /^(fsync|fdatasync)\(/ {
  pid = $1
  if ($0 ~ /<unfinished \.\.\.>$/) {
    syncs++
    entry[syncs] = $2 * 1000
    exit_[syncs] = -1
    sk[syncs] = kind(fd_path(substr($0, index($0, $3))))
    open_sync[pid] = syncs
  } else {
    syncs++
    entry[syncs] = $2 * 1000
    exit_[syncs] = entry[syncs] + duration($0) * 1000
    sk[syncs] = kind(fd_path(substr($0, index($0, $3))))
  }
  next
}
$3 == "<..." && ($4 == "fsync" || $4 == "fdatasync") {
  pid = $1
  if (pid in open_sync) {
    i = open_sync[pid]
    exit_[i] = entry[i] + duration($0) * 1000
    delete open_sync[pid]
  }
  next
}

END {
  last = 0
  for (e = 1; e <= events; e++) if (ev_time[e] <= loss) last = e
  if (last == 0) { print "startup"; exit }
  name = ev_name[last]
  if (name == "end") { print "finished"; exit }
  if (name == "session-end") { print "between-sessions"; exit }
  if (name == "mount-start") { print "mount-start"; exit }
  if (name == "burst-start") { print "burst"; exit }
  if (name == "pause-start") { print "pause"; exit }
  if (name == "unmount-start") { print "unmount"; exit }
  if (name != "session-start") { print "unknown"; exit }
  # Without a trace file. An empty trace means that the session has not synced anything yet.
  if (ARGC < 3) { print "session"; exit }

  # The syncs of this session, in the order of their start. A sync without an end was still
  # running when the trace ended.
  start = ev_time[last]
  n = 0
  for (i = 1; i <= syncs; i++) {
    if (entry[i] < start) continue
    n++
    s_entry[n] = entry[i]
    s_exit[n] = exit_[i] < 0 ? 1e300 : exit_[i]
    s_kind[n] = sk[i]
  }
  for (i = 2; i <= n; i++) {
    for (j = i; j > 1 && s_entry[j - 1] > s_entry[j]; j--) {
      t = s_entry[j]; s_entry[j] = s_entry[j - 1]; s_entry[j - 1] = t
      t = s_exit[j]; s_exit[j] = s_exit[j - 1]; s_exit[j - 1] = t
      t = s_kind[j]; s_kind[j] = s_kind[j - 1]; s_kind[j - 1] = t
    }
  }

  first_db = 0
  for (i = 1; i <= n; i++) if (s_kind[i] == "db") { first_db = i; break }
  if (first_db == 0 || loss < s_exit[first_db]) {
    if (first_db > 0) {
      checkpoint_start = s_entry[first_db]
      for (i = first_db - 1; i >= 1; i--) {
        if (s_kind[i] == "wal") { checkpoint_start = s_entry[i]; break }
      }
      if (loss >= checkpoint_start) { print "checkpoint"; exit }
    }
    print "session-start"
    exit
  }

  state = "writing"
  running = 0
  for (i = first_db + 1; i <= n && s_entry[i] <= loss; i++) {
    if (loss < s_exit[i]) { running = i; break }
    if (s_kind[i] == "store") state = "sync-to-commit"
    else if (s_kind[i] == "wal" && state == "sync-to-commit") state = "after-commit"
  }
  if (running > 0 && s_kind[running] == "store") { print "store-sync"; exit }
  if (running > 0 && s_kind[running] == "record") {
    print (state == "sync-to-commit" ? "high-water" : "record")
    exit
  }
  print state
}
