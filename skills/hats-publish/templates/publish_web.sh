#!/usr/bin/env bash
# publish_web.sh — copy a built HATS collection to the public web host and expose it at <WEB_URL>/<link>.
#
# Usage:  publish_web.sh [--config catalog.toml] [--check | --yes [--replace]] [-h]
#
# Reads catalog.toml ([run], [names], [hosting], [properties]) and the HATS_PUBLISH_WEB_* site variables
# (CONFIG.md; `export HATS_PUBLISH_SITE_ENV=<site file>` to load the team defaults). <link> is
# [hosting].web_link_name, else [names].public_name, else [names].collection. Two layouts (HATS_PUBLISH_WEB_LAYOUT):
#   published (default): one flat store. The copy goes to <WEB_DATA_ROOT>/<collection>[_<version>]/ on
#     <WEB_DATA_HOST>; the web server serves <WEB_PUBLISHED_DIR> (default <WEB_DATA_ROOT>/published), so the public
#     URL is the RELATIVE symlink <WEB_PUBLISHED_DIR>/<link> -> ../<collection>[_<version>], switched atomically.
#     Data host, published directory and .htaccess are on one host and one filesystem.
#   webtree: the copy goes to <WEB_DATA_ROOT>/<survey>/<collection>[_<version>]/ on <WEB_DATA_HOST>; the public URL is
#     an absolute symlink in <WEB_ROOT> on <WEB_HOST> to the copy as seen from there (<WEB_DATA_ROOT_ON_WEB>/...);
#     with a version, the stable path <WEB_DATA_ROOT>/<survey>/<collection> is a symlink switched to the new version.
# Steps:
#   a. rsync the local collection to the destination (HATS_PUBLISH_RSYNC_STREAMS > 1: that many parallel rsync
#      streams over size-balanced file lists, logins staggered by 0.5 s, every exit code checked)
#   b. set the unix group on the copy (HATS_PUBLISH_WEB_GROUP)
#   c. integrity: sha256 manifest of every local file verified on the data host, plus file counts
#   d. per-copy properties on the COPY only: hats_status, hats_service_url (<WEB_URL>/<link>/<table> for every
#      table), relative hats_primary_table_url, written to `hats.properties` (and to a legacy `properties` copy when
#      one exists) of the main catalog and every margin/index table; files already stamped are not rewritten
#   e. the public symlink (and, webtree with a version, the stable symlink)
#   f. public check: collection.properties over HTTP (retried for up to HATS_PUBLISH_PUBLIC_WAIT_S seconds: a new
#      link can answer 404 for a few seconds), then an lsdb open test; on failure the links are pointed back to
#      their previous targets (or removed when there were none) and the script stops
#   g. autoindex description in .htaccess: an existing entry for the link is replaced in place, a new one is inserted
#      before any existing prefix-matching entry; the file is rewritten in place after a backup into the work
#      directory, read back, and restored when the listing <WEB_URL>/ stops answering 200
# --check performs only read-only probes and reports what would change, including the file count of an existing
# copy and the files in it that the local collection does not have; --yes is required to write anything.
# When the destination already holds files that the local collection does not have, --yes stops before writing
# unless --replace is given, which deletes them (rsync --delete).
# published layout: a destination that a link in the published directory serves is never written into. When its
# data files already equal the local collection, --yes only re-stamps changed property files and checks the link
# (a repeated run is a no-op); otherwise it stops: set [hosting].version so the copy goes beside the served one and
# the link is switched after the checks. A destination that is not a HATS collection (no collection.properties,
# top-level symlinks, or top-level directories that are not tables and that the local collection does not have)
# stops the script, also with --replace.
# webtree layout, versioned ([hosting].version): the stable path is a relative symlink to the versioned directory,
# switched only after the copy, the checksums, the properties and the public open test succeeded; the previous
# target stays on disk and is named as the copy to retire later. A real directory at the stable path (a legacy
# unversioned copy) stops the script with the rename to run first: the script never renames or deletes a served copy.
# Both layouts refuse to write when [run].reimport_from or the local collection is the destination or inside it (a
# comparison of paths, meaningful when the data store is mounted on this machine too).
# HATS_PUBLISH_WEB_DATA_HOST=local (and HATS_PUBLISH_WEB_HOST=local) runs the host commands on this machine: the
# store is mounted here (also used for tests).
# Free-space guard: before the first write and in --check, the destination needs 1.2 x build + HATS_PUBLISH_MIN_FREE_GB.
set -euo pipefail

CONFIG="catalog.toml"
CHECK=0
YES=0
REPLACE=0
for arg in "$@"; do
  case "$arg" in
    --check) CHECK=1 ;;
    --yes) YES=1 ;;
    --replace) REPLACE=1 ;;
    --config=*) CONFIG="${arg#--config=}" ;;
    -h|--help) awk 'NR > 1 && /^#/ {sub(/^# ?/, ""); print; next} NR > 1 {exit}' "$0"; exit 0 ;;
    --config) ;;  # value follows
    *) [ "${prev:-}" = "--config" ] && CONFIG="$arg" ;;
  esac
  prev="$arg"
done

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1090
source "${HATS_PUBLISH_SITE_ENV:-/dev/null}"
LAYOUT="${HATS_PUBLISH_WEB_LAYOUT:-published}"
case "$LAYOUT" in
  published) REQUIRED="HATS_PUBLISH_WEB_URL HATS_PUBLISH_WEB_DATA_HOST HATS_PUBLISH_WEB_DATA_ROOT" ;;
  webtree) REQUIRED="HATS_PUBLISH_WEB_URL HATS_PUBLISH_WEB_DATA_HOST HATS_PUBLISH_WEB_DATA_ROOT HATS_PUBLISH_WEB_HOST
                     HATS_PUBLISH_WEB_DATA_ROOT_ON_WEB HATS_PUBLISH_WEB_ROOT" ;;
  *) echo "HATS_PUBLISH_WEB_LAYOUT must be 'published' or 'webtree', not '$LAYOUT' (see CONFIG.md)" >&2; exit 2 ;;
esac
for v in $REQUIRED; do
  [ -n "${!v:-}" ] || { echo "missing site variable $v for the $LAYOUT layout (see CONFIG.md)" >&2; exit 2; }
done
WEB_URL="${HATS_PUBLISH_WEB_URL%/}"
DATA_ROOT="${HATS_PUBLISH_WEB_DATA_ROOT%/}"
PUBLISHED_DIR="${HATS_PUBLISH_WEB_PUBLISHED_DIR:-$DATA_ROOT/published}"; PUBLISHED_DIR="${PUBLISHED_DIR%/}"
WEB_USER="${HATS_PUBLISH_WEB_USER:-$USER}"
WEB_GROUP="${HATS_PUBLISH_WEB_GROUP:-}"
STREAMS="${HATS_PUBLISH_RSYNC_STREAMS:-1}"
PUBLIC_WAIT_S="${HATS_PUBLISH_PUBLIC_WAIT_S:-60}"
[[ "$STREAMS" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "HATS_PUBLISH_RSYNC_STREAMS must be a whole number from 1: '$STREAMS'" >&2; exit 2; }
[[ "$PUBLIC_WAIT_S" =~ ^[0-9]{1,5}$ ]] || { echo "HATS_PUBLISH_PUBLIC_WAIT_S must be a whole number of seconds: '$PUBLIC_WAIT_S'" >&2; exit 2; }
SSH="ssh -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=30"
DATA_HOST="local"; RT=""               # RT: the rsync prefix of the destination ("" = a local path)
if [ "$HATS_PUBLISH_WEB_DATA_HOST" != local ]; then DATA_HOST="$WEB_USER@$HATS_PUBLISH_WEB_DATA_HOST"; RT="$DATA_HOST:"; fi
WEB_HOST="$DATA_HOST"
if [ "$LAYOUT" = webtree ]; then
  WEB_HOST="local"; [ "$HATS_PUBLISH_WEB_HOST" = local ] || WEB_HOST="$WEB_USER@$HATS_PUBLISH_WEB_HOST"
fi
RSYNC=(rsync -a --chmod=D2775,F664)
[ -z "$RT" ] || RSYNC+=(-e "$SSH")
# a command on a host ("local" = this machine). on_host gives it no stdin: a script fed to bash on stdin would
# otherwise lose the rest of itself to the first ssh. on_host_in passes stdin (here-strings) through.
on_host() { if [ "$1" = local ]; then bash -c "$2" < /dev/null; else $SSH -n "$1" "$2"; fi; }
on_host_in() { if [ "$1" = local ]; then bash -c "$2"; else $SSH "$1" "$2"; fi; }

# ---- configuration -> shell variables (via the shared loader) -------------------------------------------------
eval "$(python - "$CONFIG" "$HERE" <<'PY'
import re, shlex, sys
sys.path.insert(0, sys.argv[2])
from _common import load_config
cfg = load_config(sys.argv[1])
targets = list(cfg["hosting"].get("targets") or ["mirror", "web"])
version = str(cfg["hosting"].get("version") or "")
if version and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", version):
    raise SystemExit(f"[hosting].version may only contain letters, digits, '.', '_' and '-': {version!r}")
reimport = cfg["run"].get("reimport_from") or ""
link = cfg["hosting"].get("web_link_name") or cfg["names"].get("public_name") or cfg["names"]["collection"]
desc = cfg["hosting"].get("autoindex_description") or cfg["properties"].get("obs_title") or cfg["names"]["collection"]
status = "main" if targets and targets[0] == "web" else "mirror"
print(f"SURVEY={shlex.quote(cfg['run']['survey'])}")
print(f"COLLECTION={shlex.quote(cfg['names']['collection'])}")
print(f"CATALOG={shlex.quote(cfg['names']['catalog'])}")
print(f"LINK={shlex.quote(link)}")
print(f"DESC={shlex.quote(desc)}")
print(f"STATUS={status}")
print(f"VERSION={shlex.quote(version)}")
print(f"REIMPORT_FROM={shlex.quote('' if not reimport or '://' in reimport else str(cfg.path(reimport)))}")
print(f"SRC={shlex.quote(str(cfg.collection_path))}")
print(f"WORK_DIR={shlex.quote(str(cfg.work_dir))}")
import base64
print(f"LINK_B64={base64.b64encode(link.encode()).decode()}")
print(f"DESC_B64={base64.b64encode(desc.encode()).decode()}")
PY
)"
export HATS_PUBLISH_RUNLOG="$WORK_DIR/runlog.jsonl"
log() { python "$HERE/run_log.py" event publish-web --note "$1" >/dev/null 2>&1 || true; }
step() { printf '\n== %s\n' "$*"; }

PUBLIC="$WEB_URL/$LINK"
SUFFIX=""; [ -z "$VERSION" ] || SUFFIX="_$VERSION"
if [ "$LAYOUT" = webtree ]; then
  SURVEY_DIR="$DATA_ROOT/$SURVEY"
  STABLE="$SURVEY_DIR/$COLLECTION"                     # the stable path in the data store (a symlink when versioned)
  DEST="$STABLE$SUFFIX"                                # where the copy goes
  DEST_ON_WEB="$HATS_PUBLISH_WEB_DATA_ROOT_ON_WEB/$SURVEY/$COLLECTION$SUFFIX"   # the web link targets the versioned directory
  HTACCESS="$HATS_PUBLISH_WEB_ROOT/.htaccess"
  LINK_PATH="$HATS_PUBLISH_WEB_ROOT/$LINK"
else
  DEST="$DATA_ROOT/$COLLECTION$SUFFIX"
  HTACCESS="$PUBLISHED_DIR/.htaccess"
  LINK_PATH="$PUBLISHED_DIR/$LINK"
  LINK_TARGET="$(python -c 'import posixpath, sys; print(posixpath.relpath(sys.argv[1], sys.argv[2]))' "$DEST" "$PUBLISHED_DIR")"
fi
[ -d "$SRC" ] || { echo "local collection not found: $SRC" >&2; exit 2; }
# top-level names of the local collection: what an existing destination may hold besides HATS tables
SRC_TOP="$(cd "$SRC" && for e in * .[!.]*; do { [ -e "$e" ] || [ -L "$e" ]; } && printf '%s ' "$e"; done; true)"

# ---- stdlib-only python run on the data host to stamp per-copy properties (python >= 3.6) --------------------
read -r -d '' STAMP_PY <<'PY' || true
import sys
from pathlib import Path
root, catalog, status, base = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
dry = len(sys.argv) > 5 and sys.argv[5] == "1"
def rewrite(path, props):
    old = path.read_text(encoding="utf-8"); seen = set(); out = []
    for line in old.splitlines():
        if "=" in line and not line.startswith("#"):
            key = line.split("=", 1)[0]
            if key in props:
                out.append(f"{key}={props[key]}"); seen.add(key); continue
        out.append(line)
    out += [f"{k}={v}" for k, v in props.items() if k not in seen]
    new = "\n".join(out) + "\n"
    if new == old:
        return False
    if not dry:
        path.write_text(new, encoding="utf-8")
    return True
tables = [p for p in sorted(root.iterdir()) if p.is_dir() and ((p / "properties").exists() or (p / "hats.properties").exists())]
changed = same = 0
for table in tables:
    props = {"hats_status": f"public {status} clonableOnce"}
    if base:
        props["hats_service_url"] = f"{base}/{table.name}"   # every table: its own directory URL
    for f in (table / "hats.properties", table / "properties"):
        if not f.exists():
            continue
        p = dict(props)
        if table.name != catalog and "hats_primary_table_url=" in f.read_text(encoding="utf-8"):
            p["hats_primary_table_url"] = f"../{catalog}"
        if rewrite(f, p):
            changed += 1
        else:
            same += 1
verb = "would rewrite" if dry else "stamped"
print(f"{verb} {changed} property files, {same} already stamped, in {len(tables)} tables (hats_status=public {status} clonableOnce)")
PY

# ---- stdlib-only python run on the host of .htaccess to insert the autoindex description ---------------------
read -r -d '' HTACCESS_PY <<'PY' || true
import re, sys
from pathlib import Path
import base64
path, check = Path(sys.argv[1]), sys.argv[4] == "1"
remote_backup = len(sys.argv) > 5 and sys.argv[5] == "1"
link = base64.b64decode(sys.argv[2]).decode(); desc = base64.b64decode(sys.argv[3]).decode()   # passed base64-encoded: no shell interpolation on the remote side
# Apache reads the text as one double-quoted word: control characters (a newline would start a new directive)
# become spaces, a double quote is escaped, and a backslash is refused (before the closing quote it would escape it)
desc = " ".join(re.sub(r"[\x00-\x1f\x7f]", " ", desc).split())
if not desc or "\\" in desc:
    sys.exit(f"refusing autoindex description {desc!r}: empty or contains a backslash")
desc = desc.replace('"', '\\"')
new = f'AddDescription "{desc}" {link} {link}/'
raw = path.read_text(encoding="utf-8") if path.exists() else ""
old = raw.splitlines()
def entry_name(line):
    # both forms seen in hand-written files: `AddDescription "text" name` and `AddDescription "text" name name/`
    parts = line.split()
    if len(parts) < 3 or parts[0] != "AddDescription":
        return None
    return parts[-2] if parts[-1] == parts[-2] + "/" else parts[-1].rstrip("/")
same = [i for i, line in enumerate(old) if entry_name(line) == link]
if same and old[same[0]] == new and len(same) == 1:
    print("autoindex description already present"); sys.exit(0)
if same:
    # replace the first entry for this link in place (Apache uses the first match) and drop later duplicates
    at = same[0]
    lines = [new if i == at else line for i, line in enumerate(old) if i == at or i not in same]
    action = f"replace line {at + 1} ({old[at]})" + (f" and remove {len(same) - 1} later duplicate(s)" if len(same) > 1 else "")
else:
    at = len(old)
    for i, line in enumerate(old):
        name = entry_name(line)
        if name and link.startswith(name) and name != link:
            at = i; break
    lines = old[:at] + [new] + old[at:]
    action = f"insert at line {at + 1}"
if check:
    print(f"would {action}: {new}"); sys.exit(0)
if remote_backup:
    try:
        path.with_name(path.name + ".bak").write_text(raw, encoding="utf-8")   # best-effort backup next to the file
    except OSError:
        pass
text = "\n".join(lines) + "\n"
path.write_text(text, encoding="utf-8")          # truncate and rewrite in place: the file may belong to another user, and renames fail in sticky directories
if path.read_text(encoding="utf-8") != text:
    path.write_text(raw, encoding="utf-8")       # put the previous content back
    sys.exit("unexpected .htaccess content after writing: previous content restored")
print(f"{action}: {new}")
PY

# shell function shared by the probes: is a directory a HATS collection (and nothing else)?
read -r -d '' IS_COLL_SH <<'SH' || true
# $1 = directory, $ALLOW = " <top-level names of the local collection> ". Prints nothing for a copy of a HATS
# collection (complete or interrupted), else the reasons: a top-level symlink; a top-level directory that is not a
# HATS table and not in the local collection (raw files, a build tree, a working directory); without
# collection.properties, a top-level file the local collection does not have.
is_coll() {
  d=$1; why=""; props=0
  [ -f "$d/collection.properties" ] && props=1
  for e in "$d"/* "$d"/.[!.]*; do
    [ -e "$e" ] || [ -L "$e" ] || continue
    n=${e##*/}
    case "$ALLOW" in *" $n "*) known=1 ;; *) known=0 ;; esac
    if [ -L "$e" ]; then why="$why${why:+; }top-level symlink $n"
    elif [ -d "$e" ]; then
      [ "$known" = 1 ] || [ -f "$e/hats.properties" ] || [ -f "$e/properties" ] || why="$why${why:+; }top-level directory $n is not a HATS table"
    elif [ "$props" = 0 ] && [ "$known" = 0 ]; then why="$why${why:+; }no collection.properties and a file $n the build does not have"
    fi
  done
  printf '%s' "$why" | cut -c1-400
}
SH

read -r -d '' STABLE_PROBE <<SH || true
$IS_COLL_SH
# args: stable path, main catalog name, destination, top-level names of the local collection. Prints the state of the stable path, the
# resolved destination and "end" (output without "end" means the probe did not complete).
s=\$1; cat=\$2; dest=\$3; ALLOW=" \$4 "
if [ -L "\$s" ]; then
  printf 'symlink\t%s\t%s\n' "\$(readlink "\$s")" "\$(readlink -m "\$s")"
elif [ -d "\$s" ] && [ -n "\$(is_coll "\$s")" ]; then
  printf 'notcollection\t%s\n' "\$(is_coll "\$s")"
elif [ -d "\$s" ]; then
  label=""; from="the directory's modification time"
  for f in "\$s/collection.properties" "\$s/\$cat/hats.properties" "\$s/\$cat/properties"; do
    [ -r "\$f" ] || continue
    label=\$(sed -n 's/^hats_creation_date *= *\([0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]\).*/\1/p' "\$f" | head -1)
    if [ -n "\$label" ]; then from="hats_creation_date in \${f#"\$s"/}"; break; fi
  done
  [ -n "\$label" ] || label=\$(date -r "\$s" +%Y-%m-%d 2>/dev/null || echo old)
  taken=0; if [ -e "\${s}_\$label" ] || [ -L "\${s}_\$label" ]; then taken=1; fi
  printf 'dir\t%s\t%s\t%s\n' "\$label" "\$taken" "\$from"
elif [ -e "\$s" ]; then
  printf 'other\n'
else
  printf 'absent\n'
fi
why=""; if [ "\$dest" != "\$s" ] && [ -d "\$dest" ] && [ ! -L "\$dest" ]; then why=\$(is_coll "\$dest"); fi
printf 'destwhy\t%s\n' "\$why"
printf 'dest\t%s\n' "\$(readlink -m "\$dest")"
echo end
SH

# published layout: the destination, the published directory, the link, and every link that serves the destination
read -r -d '' FLAT_PROBE <<SH || true
$IS_COLL_SH
# args: destination, published directory, link name, top-level names of the local collection. Prints one line per fact and "end".
dest=\$1; pub=\$2; link=\$3; ALLOW=" \$4 "
if [ -L "\$dest" ]; then printf 'dest\tsymlink\t%s\n' "\$(readlink "\$dest")"
elif [ -d "\$dest" ]; then why=\$(is_coll "\$dest")
  if [ -z "\$why" ]; then printf 'dest\tcollection\n'; else printf 'dest\tnotcollection\t%s\n' "\$why"; fi
elif [ -e "\$dest" ]; then printf 'dest\tother\n'
else printf 'dest\tabsent\n'; fi
real=\$(readlink -m "\$dest")
printf 'destreal\t%s\n' "\$real"
if [ -d "\$pub" ]; then printf 'pub\tok\n'; else printf 'pub\tmissing\n'; fi
l="\$pub/\$link"
if [ -L "\$l" ]; then printf 'link\tsymlink\t%s\t%s\n' "\$(readlink "\$l")" "\$(readlink -m "\$l")"
elif [ -e "\$l" ]; then printf 'link\tother\n'
else printf 'link\tabsent\n'; fi
if [ -d "\$pub" ]; then
  for e in "\$pub"/* "\$pub"/.[!.]*; do
    [ -L "\$e" ] || continue
    [ "\$(readlink -m "\$e")" = "\$real" ] && printf 'servedby\t%s\n' "\${e##*/}"
  done
fi
echo end
SH

# args: published directory, link name, target relative to the published directory (empty = remove the link),
# group or "". Points the link at the target atomically (a new symlink renamed over the old one).
read -r -d '' PUBLINK_SH <<'SH' || true
set -eu
cd "$1"
if [ -e "$2" ] && [ ! -L "$2" ]; then echo "refusing: $1/$2 exists and is not a symlink" >&2; exit 1; fi
if [ -z "$3" ]; then rm -f "$2"; echo "removed link $1/$2"; exit 0; fi
[ -d "$3" ] || { echo "refusing: $3 (from $1) is not a directory" >&2; exit 1; }
tmp=".$2.new.$$"
ln -sfn "$3" "$tmp"
if [ -n "$4" ]; then chgrp -h "$4" "$tmp" 2>/dev/null || true; fi
mv -T "$tmp" "$2"
echo "$1/$2 -> $(readlink "$2")"
SH

# args: survey directory, stable name, new target (a name in the survey directory; empty = remove the symlink),
# group or "". Points the stable symlink at the target atomically (a new symlink renamed over the old one).
read -r -d '' SWITCH_SH <<'SH' || true
set -eu
cd "$1"
if [ -e "$2" ] && [ ! -L "$2" ]; then echo "refusing: $1/$2 is no longer a symlink" >&2; exit 1; fi
if [ -z "$3" ]; then rm -f "$2"; echo "removed symlink $1/$2"; exit 0; fi
[ -d "$3" ] || { echo "refusing: $1/$3 is not a directory" >&2; exit 1; }
tmp=".$2.switch.$$"
ln -sfn "$3" "$tmp"
if [ -n "$4" ]; then chgrp -h "$4" "$tmp" 2>/dev/null || true; fi
mv -T "$tmp" "$2"
echo "$1/$2 -> $(readlink "$2")"
SH

read -r -d '' LINK_PROBE <<'SH' || true
# arg: the web link. Prints its state and "end".
l=$1
if [ -L "$l" ]; then printf 'symlink\t%s\n' "$(readlink "$l")"; elif [ -e "$l" ]; then echo other; else echo absent; fi
echo end
SH

BLOCKED=0
under() { [ "$1" = "$2" ] || [ "${1#"$2"/}" != "$1" ]; }   # $1 is $2 or inside it

# ---- webtree layout: state of the stable path ------------------------------------------------------------------
STABLE_STATE=""; STABLE_LINK=""; STABLE_TARGET=""; STABLE_LABEL=""; STABLE_TAKEN=0; STABLE_LABEL_FROM=""; STABLE_WHY=""
DEST_REAL="$DEST"; DEST_WHY=""   # the destination resolved on the data host, and why it is not a collection
parse_probe() {   # $1 = output of STABLE_PROBE; sets STABLE_* and DEST_REAL; fails on incomplete output
  [ "$(tail -n 1 <<< "$1")" = "end" ] || return 1
  local line; line="$(head -n 1 <<< "$1")"
  STABLE_STATE="${line%%$'\t'*}"
  case "$STABLE_STATE" in
    symlink) IFS=$'\t' read -r _ STABLE_LINK STABLE_TARGET <<< "$line" ;;
    dir) IFS=$'\t' read -r _ STABLE_LABEL STABLE_TAKEN STABLE_LABEL_FROM <<< "$line" ;;
    notcollection) STABLE_WHY="${line#notcollection$'\t'}" ;;
    absent|other) ;;
    *) return 1 ;;
  esac
  DEST_WHY="$(sed -n 's/^destwhy\t//p' <<< "$1")"
  DEST_REAL="$(sed -n 's/^dest\t//p' <<< "$1")"
  [ -n "$DEST_REAL" ]
}
probe_stable() {   # reads the stable path's state on the data host; a failed ssh is an error, not "absent"
  local out rc=0
  out="$(on_host_in "$DATA_HOST" "bash -s -- '$STABLE' '$CATALOG' '$DEST' '$SRC_TOP'" <<< "$STABLE_PROBE" 2> "$ERR")" || rc=$?
  { [ "$rc" -eq 0 ] && parse_probe "$out"; } \
    || { echo "cannot read the state of $DATA_HOST:$STABLE (exit $rc):" >&2; echo "$out" >&2; cat "$ERR" >&2; exit 1; }
}
report_stable() {   # prints the stable path state; sets BLOCKED for a state the script does not change
  local ver="${COLLECTION}_$VERSION" new="${COLLECTION}_$STABLE_LABEL"
  case "$STABLE_STATE" in
    absent) echo "stable path: $DATA_HOST:$STABLE (absent): created as a symlink -> $ver after the copy" ;;
    symlink)
      if [ "$STABLE_TARGET" = "$DEST_REAL" ]; then
        echo "stable path: $DATA_HOST:$STABLE -> $STABLE_LINK: already this version (a push writes into the served" \
             "copy; a new build takes a new [hosting].version)"
      else
        echo "stable path: $DATA_HOST:$STABLE -> $STABLE_LINK: re-pointed to $ver with the web link; the previous" \
             "target $STABLE_TARGET stays on disk as the copy to retire later"
      fi ;;
    dir)
      BLOCKED=1
      echo "STOP: stable path $DATA_HOST:$STABLE is a real directory (a legacy unversioned copy); this script never"
      echo "  renames or deletes a served copy. Rename it to a versioned name, leave a symlink in its place (the web"
      echo "  link keeps serving through it), then re-run:"
      echo "    ssh $DATA_HOST \"cd '$SURVEY_DIR' && mv -T '$COLLECTION' '$new' && ln -s '$new' '$COLLECTION'\""
      echo "  (label $STABLE_LABEL from $STABLE_LABEL_FROM)"
      if [ "$STABLE_TAKEN" = 1 ]; then echo "  $new exists already: choose another label"; fi
      if [ "$STABLE_LABEL" = "$VERSION" ]; then echo "  that label equals [hosting].version: choose another label for the old copy"; fi ;;
    notcollection)
      BLOCKED=1
      echo "STOP: $DATA_HOST:$STABLE exists and is not a HATS collection ($STABLE_WHY): a working directory or"
      echo "  another product, not a copy to replace. Choose another collection name or move it away." ;;
    other) BLOCKED=1; echo "STOP: $DATA_HOST:$STABLE exists and is neither a directory nor a symlink; move it away and re-run" ;;
  esac
  if [ -n "$DEST_WHY" ]; then
    BLOCKED=1; echo "STOP: the destination $DATA_HOST:$DEST exists and is not a HATS collection ($DEST_WHY)"
  fi
  return 0
}

# ---- published layout: state of the destination and the link -------------------------------------------------
D_STATE=""; D_WHY=""; PUB_STATE=""; L_STATE=""; L_LINK=""; L_REAL=""; SERVED_BY=""
probe_flat() {   # reads the destination and link state on the data host; a failed ssh is an error, not "absent"
  local out rc=0 line
  out="$(on_host_in "$DATA_HOST" "bash -s -- '$DEST' '$PUBLISHED_DIR' '$LINK' '$SRC_TOP'" <<< "$FLAT_PROBE" 2> "$ERR")" || rc=$?
  if [ "$rc" -ne 0 ] || [ "$(tail -n 1 <<< "$out")" != "end" ]; then
    echo "cannot read the state of $DATA_HOST:$DEST and $PUBLISHED_DIR (exit $rc):" >&2; echo "$out" >&2; cat "$ERR" >&2; exit 1
  fi
  SERVED_BY=""
  while IFS=$'\t' read -r key a b c; do
    case "$key" in
      dest) D_STATE="$a"; D_WHY="$b" ;;
      destreal) DEST_REAL="$a" ;;
      pub) PUB_STATE="$a" ;;
      link) L_STATE="$a"; L_LINK="$b"; L_REAL="$c" ;;
      servedby) SERVED_BY="$SERVED_BY${SERVED_BY:+ }$a" ;;
    esac
  done <<< "$out"
}

# ---- destination free space: 1.2 x the build plus a reserve, checked before the first write --------------------
MIN_FREE_GB="${HATS_PUBLISH_MIN_FREE_GB:-5000}"
WAIT_MIN="${HATS_PUBLISH_WAIT_FOR_SPACE_MIN:-0}"
[[ "$MIN_FREE_GB" =~ ^[0-9]{1,9}$ ]] || { echo "HATS_PUBLISH_MIN_FREE_GB must be a whole number of GB: '$MIN_FREE_GB'" >&2; exit 2; }
[[ "$WAIT_MIN" =~ ^[0-9]{1,9}$ ]] || { echo "HATS_PUBLISH_WAIT_FOR_SPACE_MIN must be a whole number of minutes: '$WAIT_MIN'" >&2; exit 2; }
# arg: destination. Prints its deepest existing ancestor and the free bytes of that filesystem.
read -r -d '' FREE_SH <<'SH' || true
set -o pipefail
p=$1
while [ ! -d "$p" ]; do p=$(dirname "$p"); done
printf '%s\n' "$p"
df -B1 --output=avail "$p" | tail -1
SH
gb() { awk -v b="$1" 'BEGIN { printf "%.1f", b / 1e9 }'; }
SPACE_AT=""; SPACE_FREE=""
free_bytes() {   # sets SPACE_AT and SPACE_FREE on the data host; a failed ssh is an error, not "enough space"
  local out rc=0
  out="$(on_host_in "$DATA_HOST" "bash -s -- '$DEST'" <<< "$FREE_SH" 2> "$ERR")" || rc=$?
  SPACE_AT="$DATA_HOST:$(head -n 1 <<< "$out")"; SPACE_FREE="$(sed -n '2p' <<< "$out" | tr -d ' ')"
  { [ "$rc" -eq 0 ] && [[ "$SPACE_FREE" =~ ^[0-9]+$ ]]; } \
    || { echo "cannot read the free space for $DATA_HOST:$DEST (exit $rc):" >&2; echo "$out" >&2; cat "$ERR" >&2; exit 1; }
}
space_guard() {   # $1 = check | wait; prints the free-space line; returns 1 when the build does not fit
  local size need deadline left
  size="$(du -sb "$SRC" | cut -f1)"
  [[ "$size" =~ ^[0-9]+$ ]] || { echo "cannot measure the size of $SRC" >&2; exit 1; }
  need=$(( size * 12 / 10 + MIN_FREE_GB * 1000000000 ))
  free_bytes
  if [ "$SPACE_FREE" -lt "$need" ] && [ "$1" = wait ] && [ "$WAIT_MIN" -gt 0 ]; then
    echo "waiting for space: free $(gb "$SPACE_FREE") GB < need $(gb "$need") GB; polling every 10 min for up to $WAIT_MIN min"
    deadline=$(( $(date +%s) + WAIT_MIN * 60 ))
    while [ "$SPACE_FREE" -lt "$need" ]; do
      left=$(( deadline - $(date +%s) ))
      [ "$left" -gt 0 ] || break
      sleep $(( left < 600 ? left : 600 ))
      free_bytes
      echo "  $(date +%H:%M) free $(gb "$SPACE_FREE") GB"
    done
  fi
  if [ "$SPACE_FREE" -ge "$need" ]; then
    echo "free space: $(gb "$SPACE_FREE") GB on $SPACE_AT, need $(gb "$need") GB" \
         "(1.2 x build $(gb "$size") GB + reserve $MIN_FREE_GB GB): ok"
    return 0
  fi
  echo "insufficient space on $SPACE_AT: free $(gb "$SPACE_FREE") GB, need $(gb "$need") GB; nothing was written" >&2
  return 1
}
switch_stable() {   # $1 = target name in the survey directory, empty = remove the stable symlink
  on_host_in "$DATA_HOST" "bash -s -- '$SURVEY_DIR' '$COLLECTION' '$1' '$WEB_GROUP'" <<< "$SWITCH_SH"
}
set_publink() {   # $1 = target relative to the published directory, empty = remove the link
  on_host_in "$DATA_HOST" "bash -s -- '$PUBLISHED_DIR' '$LINK' '$1' '$WEB_GROUP'" <<< "$PUBLINK_SH"
}

# ---- step a: the copy, as one rsync or as parallel streams -----------------------------------------------------
push_copy() {   # copies $SRC/ into $DEST/ (DELETE set by --replace); exits on any failed stream
  if [ "$STREAMS" -le 1 ]; then
    "${RSYNC[@]}" ${DELETE[@]+"${DELETE[@]}"} --info=stats1 "$SRC/" "$RT$DEST/" < /dev/null
    return
  fi
  if [ ${#DELETE[@]} -gt 0 ]; then   # --replace: delete the extra files first; this pass moves no data
    "${RSYNC[@]}" -r --delete --existing --ignore-existing "$SRC/" "$RT$DEST/" < /dev/null
  fi
  local k n=0 rc bad=0 pid
  local pids=() ks=()
  (cd "$SRC" && find . -type f -printf '%s\t%P\n' | LC_ALL=C sort -t$'\t' -k1,1nr) > "$PUSH_DIR/files.tsv"
  for k in $(seq 0 $((STREAMS - 1))); do   # largest files first, dealt out in turn: lists of about equal size
    awk -F'\t' -v n="$STREAMS" -v k="$k" '(NR - 1) % n == k {print $2}' "$PUSH_DIR/files.tsv" > "$PUSH_DIR/list.$k"
  done
  echo "$(wc -l < "$PUSH_DIR/files.tsv" | tr -d ' ') files, $(awk -F'\t' '{s += $1} END {printf "%.2f GB", s / 1e9}' "$PUSH_DIR/files.tsv")" \
       "in $STREAMS rsync streams (logins staggered by 0.5 s; all start now)"
  for k in $(seq 0 $((STREAMS - 1))); do
    [ -s "$PUSH_DIR/list.$k" ] || continue
    "${RSYNC[@]}" --files-from="$PUSH_DIR/list.$k" "$SRC/" "$RT$DEST/" > "$PUSH_DIR/rsync.$k.log" 2>&1 < /dev/null &
    pids+=("$!"); ks+=("$k"); n=$((n + 1))
    sleep 0.5   # sshd refuses connections when many are unauthenticated at once (MaxStartups)
  done
  for k in $(seq 0 $((n - 1))); do
    pid="${pids[$k]}"; rc=0; wait "$pid" || rc=$?
    if [ "$rc" -ne 0 ]; then
      bad=$((bad + 1)); echo "rsync stream ${ks[$k]} failed (exit $rc):" >&2; tail -5 "$PUSH_DIR/rsync.${ks[$k]}.log" | sed 's/^/  /' >&2
    fi
  done
  if [ "$bad" -gt 0 ]; then
    echo "$bad of $n rsync streams failed; nothing served changed. Run --yes again: rsync skips the files already copied." >&2
    exit 1
  fi
  echo "$n rsync streams finished"
}

# ---- step f: the public check, with retries -------------------------------------------------------------------
http_code() { local c; c=$(curl -sL -o /dev/null -w '%{http_code}' --max-time "${2:-30}" "$1" 2>/dev/null) || true; echo "${c:-000}"; }
public_check() {   # returns 1 when the collection is not served or does not open with lsdb
  local code rc deadline=$(( $(date +%s) + PUBLIC_WAIT_S ))
  while :; do
    code=$(http_code "$PUBLIC/collection.properties")
    [ "$code" = 200 ] && break
    [ "$(date +%s)" -lt "$deadline" ] || break
    echo "$PUBLIC/collection.properties -> HTTP $code; retrying (a new link can answer 404 for a few seconds)"
    sleep 3
  done
  echo "$PUBLIC/collection.properties -> HTTP $code"
  [ "$code" = "200" ] || { echo "public URL not serving after ${PUBLIC_WAIT_S} s" >&2; return 1; }
  while :; do
    rc=0
    python - "$PUBLIC" <<'PY' || rc=$?
import sys
try:
    import lsdb
except ImportError:
    sys.exit(3)   # not importable here: the open test is skipped, not failed
cat = lsdb.open_catalog(sys.argv[1])
info = cat.hc_structure.catalog_info
margin = cat.margin.hc_structure.catalog_info.catalog_name if cat.margin is not None else None
print(f"lsdb.open_catalog OK: {info.catalog_name}, {info.total_rows:,} rows, margin {margin}")
PY
    if [ "$rc" -eq 3 ]; then
      echo "lsdb open test skipped (lsdb not importable here); run it from an environment with lsdb before announcing"
      return 0
    fi
    [ "$rc" -eq 0 ] && return 0
    [ "$(date +%s)" -lt "$deadline" ] || break
    echo "lsdb.open_catalog failed (exit $rc); retrying in 5 s"
    sleep 5
  done
  echo "lsdb.open_catalog($PUBLIC) failed (exit $rc)" >&2
  return 1
}

# ---- step g: .htaccess, backed up into the work directory, listing checked afterwards --------------------------
htaccess_step() {   # $1 = host of .htaccess, $2 = 1 for an extra best-effort backup next to the file
  local bak before after
  bak="$WORK_DIR/htaccess.$(date -u +%Y%m%dT%H%M%SZ).bak"
  on_host "$1" "if [ -f '$HTACCESS' ]; then cat '$HTACCESS'; fi" > "$bak" \
    || { echo "cannot read $1:$HTACCESS for the backup; .htaccess not changed" >&2; return 1; }
  echo "backup of $HTACCESS: $bak"
  before=$(http_code "$WEB_URL/")
  on_host_in "$1" "PYTHONIOENCODING=utf-8 python3 - '$HTACCESS' '$LINK_B64' '$DESC_B64' 0 '$2'" <<< "$HTACCESS_PY" || return 1
  after=$(http_code "$WEB_URL/")
  echo "listing $WEB_URL/ -> HTTP $after (before the change: $before)"
  if [ "$before" = 200 ] && [ "$after" != 200 ]; then
    # a malformed line breaks every URL under the listing: put the previous content back (in place)
    echo "the listing stopped answering after the .htaccess change: restoring $HTACCESS from $bak" >&2
    on_host_in "$1" "cat > '$HTACCESS'" < "$bak" && echo "restored; listing -> HTTP $(http_code "$WEB_URL/")" >&2
    return 1
  fi
}

if [ "$CHECK" -eq 0 ] && [ "$YES" -eq 0 ]; then
  echo "This writes to shared storage. Run with --check to preview, then with --yes after the user has approved." >&2
  exit 2
fi

LOCAL_LIST="$(mktemp)"; REMOTE_LIST="$(mktemp)"; MANIFEST="$(mktemp)"; ERR="$(mktemp)"; PUSH_DIR="$(mktemp -d)"
trap 'rm -rf "$LOCAL_LIST" "$REMOTE_LIST" "$MANIFEST" "$ERR" "$PUSH_DIR"' EXIT

# ---- up front, before anything is written: destination, links, input guards ------------------------------------
LINK_NOW=""; PREV=""; RETIRE=""; ALREADY=0
if [ "$LAYOUT" = webtree ]; then
  probe_stable
  if [ -n "$VERSION" ]; then
    echo "versioned destination: $DATA_HOST:$DEST (web host: $DEST_ON_WEB)"
    report_stable
  else
    echo "destination: $DATA_HOST:$DEST (webtree layout without a version: [hosting].version is empty)"
    if [ "$STABLE_STATE" = "symlink" ]; then   # a versioned catalog: the unversioned path would write into the served version
      echo "refusing: $DATA_HOST:$STABLE is a symlink to $STABLE_LINK (versioned layout); set [hosting].version to a" \
           "new label. Nothing was written." >&2
      exit 1
    fi
    if [ "$STABLE_STATE" = "notcollection" ] || [ "$STABLE_STATE" = "other" ]; then report_stable; fi
  fi
  rc=0; out="$(on_host_in "$WEB_HOST" "bash -s -- '$LINK_PATH'" <<< "$LINK_PROBE" 2> "$ERR")" || rc=$?
  [ "$rc" -eq 0 ] && [ "$(tail -n 1 <<< "$out")" = "end" ] \
    || { echo "cannot read the web link $WEB_HOST:$LINK_PATH (exit $rc):" >&2; echo "$out" >&2; cat "$ERR" >&2; exit 1; }
  LINK_STATE="$(head -n 1 <<< "$out")"
  case "$LINK_STATE" in
    symlink*) LINK_NOW="${LINK_STATE#symlink$'\t'}"
              if [ "$LINK_NOW" = "$DEST_ON_WEB" ]; then echo "web link: $LINK_PATH -> $LINK_NOW (already this copy)"
              else echo "web link: $LINK_PATH -> $LINK_NOW: re-pointed to $DEST_ON_WEB after the copy"; fi ;;
    absent) echo "web link: $LINK_PATH (absent): created -> $DEST_ON_WEB after the copy" ;;
    *) BLOCKED=1; echo "STOP: web link $LINK_PATH exists and is not a symlink; move it away and re-run" ;;
  esac
else
  probe_flat
  echo "layout: published (store $DATA_HOST:$DATA_ROOT, links in $PUBLISHED_DIR)"
  case "$D_STATE" in
    absent) echo "destination: $DATA_HOST:$DEST (absent): new copy" ;;
    collection)
      if [ -n "$SERVED_BY" ]; then echo "destination: $DATA_HOST:$DEST exists and is served (published as: $SERVED_BY)"
      else echo "destination: $DATA_HOST:$DEST exists and is not served by any published link (a pushed or interrupted copy)"; fi ;;
    notcollection)
      BLOCKED=1
      echo "STOP: the destination $DATA_HOST:$DEST exists and is not a HATS collection ($D_WHY): a working directory"
      echo "  or another product. The script does not write into it, also not with --replace. Choose another"
      echo "  [names].collection or [hosting].version, or move it away." ;;
    *) BLOCKED=1; echo "STOP: $DATA_HOST:$DEST exists and is not a directory ($D_STATE); move it away and re-run" ;;
  esac
  [ "$PUB_STATE" = ok ] || { BLOCKED=1; echo "STOP: the published directory $DATA_HOST:$PUBLISHED_DIR does not exist (HATS_PUBLISH_WEB_PUBLISHED_DIR)"; }
  if [ "${LINK#*/}" != "$LINK" ] || [ "$LINK" = "." ] || [ "$LINK" = ".." ]; then
    BLOCKED=1; echo "STOP: the published layout takes a top-level link name, not '$LINK' ([hosting].web_link_name / [names].public_name)"
  fi
  if under "$DEST" "$PUBLISHED_DIR" || under "$PUBLISHED_DIR" "$DEST"; then
    BLOCKED=1; echo "STOP: the destination $DEST and the published directory $PUBLISHED_DIR overlap"
  fi
  case "$L_STATE" in
    absent) echo "link: $LINK_PATH (absent): created -> $LINK_TARGET after the copy and the checks" ;;
    symlink)
      LINK_NOW="$L_LINK"
      if [ "$L_REAL" = "$DEST_REAL" ]; then echo "link: $LINK_PATH -> $L_LINK (already this copy)"
      else echo "link: $LINK_PATH -> $L_LINK: re-pointed to $LINK_TARGET after the copy and the checks; $L_REAL stays on" \
                "disk as the previous copy to retire later"; fi ;;
    *) BLOCKED=1; echo "STOP: $LINK_PATH exists and is not a symlink; move it away and re-run" ;;
  esac
fi
for dest in "$DEST" "$DEST_REAL"; do
  if under "$(realpath -m "$SRC")" "$dest" || under "$dest" "$(realpath -m "$SRC")"; then
    echo "refusing: the local collection $SRC and the destination $dest overlap; nothing was written" >&2; exit 1
  fi
  if [ -n "$REIMPORT_FROM" ] && { under "$(realpath -m "$REIMPORT_FROM")" "$dest" || under "$dest" "$(realpath -m "$REIMPORT_FROM")"; }; then
    echo "refusing: [run].reimport_from ($(realpath -m "$REIMPORT_FROM")) is the destination $dest or overlaps it; the" \
         "copy would overwrite the input of this re-import. Set [hosting].version to a new label. Nothing was written." >&2
    exit 1
  fi
done
if [ -n "$REIMPORT_FROM" ] && [ "$STABLE_STATE" = "symlink" ] && under "$(realpath -m "$REIMPORT_FROM")" "$STABLE_TARGET"; then
  echo "note: [run].reimport_from is the copy the stable path serves now ($STABLE_TARGET); it is not written and" \
       "stays on disk as the previous version"
fi
SPACE_OK=1
if [ "$CHECK" -eq 1 ] && [ "$BLOCKED" -eq 0 ]; then space_guard check || SPACE_OK=0; fi
[ "$BLOCKED" -eq 0 ] || { echo "nothing was written" >&2; exit 1; }

# the files of the existing copy that the local collection does not have (rsync without --delete keeps them)
(cd "$SRC" && find . -type f | sed 's|^\./||' | LC_ALL=C sort) > "$LOCAL_LIST"
rc=0
remote=$(on_host "$DATA_HOST" "if [ -d '$DEST' ]; then echo present; cd '$DEST' && find . -type f | sed 's|^\./||' | LC_ALL=C sort; else echo absent; fi" 2> "$ERR") || rc=$?
[ "$rc" -eq 0 ] || { echo "cannot list $DATA_HOST:$DEST (exit $rc):" >&2; cat "$ERR" >&2; exit 1; }
DEST_EXISTS=0; [ "$(head -1 <<< "$remote")" = "present" ] && DEST_EXISTS=1
tail -n +2 <<< "$remote" | grep -v '^$' > "$REMOTE_LIST" || true
EXTRA_N=$(LC_ALL=C comm -13 "$LOCAL_LIST" "$REMOTE_LIST" | wc -l | tr -d ' ')
# files that differ: all of them, and those other than the per-copy property files (which differ once stamped)
N_ALL=$(wc -l < "$LOCAL_LIST" | tr -d ' '); N_DATA=$N_ALL
if [ "$DEST_EXISTS" -eq 1 ]; then
  rc=0; out=$("${RSYNC[@]}" --dry-run --itemize-changes "$SRC/" "$RT$DEST/" 2>&1 < /dev/null) || rc=$?
  [ "$rc" -eq 0 ] || { echo "rsync dry run failed (exit $rc); nothing was written:" >&2; grep -v '^[.<>ch][fdL]' <<< "$out" | tail -20 >&2; exit 1; }
  N_ALL=$(grep -c '^[<>]f' <<< "$out" || true)
  N_DATA=$(grep '^[<>]f' <<< "$out" | grep -c -v -E ' [^/]+/(hats\.)?properties$' || true)
fi
if [ "$LAYOUT" = published ] && [ -n "$SERVED_BY" ]; then
  if [ "$N_DATA" -gt 0 ] || [ "$EXTRA_N" -gt 0 ]; then
    echo "STOP: $DATA_HOST:$DEST is served (as $SERVED_BY) and differs from the local collection ($N_DATA files to" >&2
    echo "  transfer, $EXTRA_N files the local collection does not have). The script never writes data into a served" >&2
    echo "  copy: users would read a mix of old and new files while it runs. Set [hosting].version (the copy goes to" >&2
    echo "  ${DEST##*/}_<version> and the link is switched after the checks), or unpublish the copy first." >&2
    echo "nothing was written" >&2
    exit 1
  fi
  ALREADY=1   # the served copy holds the same data: only the properties and the links are checked
fi

if [ "$CHECK" -eq 1 ]; then
  step "check: rsync dry run $SRC -> $DATA_HOST:$DEST"
  echo "files that would be transferred: $N_ALL of $(wc -l < "$LOCAL_LIST" | tr -d ' ') ($N_DATA other than per-copy property files)"
  if [ "$DEST_EXISTS" -eq 1 ]; then
    echo "copy exists: $(wc -l < "$REMOTE_LIST" | tr -d ' ') files; $EXTRA_N of them are not in the local collection"
    [ "$EXTRA_N" -gt 0 ] && LC_ALL=C comm -13 "$LOCAL_LIST" "$REMOTE_LIST" | head -10 | sed 's/^/  extra: /' \
      && echo "  --yes stops on these; --yes --replace deletes them"
    on_host_in "$DATA_HOST" "python3 - '$DEST' '$CATALOG' '$STATUS' '$PUBLIC' 1" <<< "$STAMP_PY" | sed 's/^/properties: /'
    [ "$ALREADY" -eq 0 ] || echo "the served copy holds the same data: --yes re-stamps changed property files only, no copy"
  else
    echo "copy absent"
  fi
  [ "$STREAMS" -le 1 ] || echo "copy with $STREAMS parallel rsync streams"
  step "check: autoindex description ($HTACCESS)"
  on_host_in "$WEB_HOST" "PYTHONIOENCODING=utf-8 python3 - '$HTACCESS' '$LINK_B64' '$DESC_B64' 1" <<< "$HTACCESS_PY"
  step "check: public URL"
  code=$(http_code "$PUBLIC/collection.properties")
  echo "$PUBLIC/collection.properties -> HTTP $code"
  linked=1
  if [ "$LAYOUT" = webtree ]; then
    [ "$LINK_NOW" = "$DEST_ON_WEB" ] || linked=0
    if [ -n "$VERSION" ] && { [ "$STABLE_STATE" != "symlink" ] || [ "$STABLE_TARGET" != "$DEST_REAL" ]; }; then linked=0; fi
  else
    [ "$L_STATE" = symlink ] && [ "$L_REAL" = "$DEST_REAL" ] || linked=0
  fi
  if [ "$N_DATA" = "0" ] && [ "$EXTRA_N" = "0" ] && [ "$code" = "200" ] && [ "$linked" = 1 ]; then echo "nothing to do"; fi
  [ "$SPACE_OK" -eq 1 ] || exit 1
  exit 0
fi

if [ "$ALREADY" -eq 1 ]; then
  step "a-c. the served copy $DATA_HOST:$DEST already holds the local collection's data files: no copy"
else
  DELETE=()
  if [ "$EXTRA_N" -gt 0 ]; then
    if [ "$REPLACE" -eq 0 ]; then
      echo "$DATA_HOST:$DEST holds $EXTRA_N files that the local collection does not have, e.g.:" >&2
      LC_ALL=C comm -13 "$LOCAL_LIST" "$REMOTE_LIST" | head -10 | sed 's/^/  /' >&2
      echo "nothing was written. Re-run with --yes --replace to delete them, or publish under a new collection name." >&2
      exit 1
    fi
    DELETE=(--delete); echo "--replace: $EXTRA_N files on the copy that the local collection does not have will be deleted"
  fi

  space_guard wait || exit 1

  step "a. rsync $SRC -> $DATA_HOST:$DEST"
  if [ "$LAYOUT" = webtree ]; then
    # a new survey directory gets the same mode (and group) as the copies, not the login umask
    on_host "$DATA_HOST" "[ -d '$SURVEY_DIR' ] || { mkdir -m 2775 '$SURVEY_DIR'${WEB_GROUP:+ && chgrp '$WEB_GROUP' '$SURVEY_DIR'}; }; mkdir -p '$DEST'"
  else
    on_host "$DATA_HOST" "[ -d '$DEST' ] || { mkdir -m 2775 '$DEST'${WEB_GROUP:+ && chgrp '$WEB_GROUP' '$DEST'}; }"
  fi
  push_copy
  log "rsync to web data host done"

  if [ -n "$WEB_GROUP" ]; then
    step "b. chgrp -R $WEB_GROUP"
    on_host "$DATA_HOST" "chgrp -R '$WEB_GROUP' '$DEST'"
  fi

  step "c. integrity: sha256 manifest"
  (cd "$SRC" && find . -type f | LC_ALL=C sort | sed 's|^\./||' | xargs -d '\n' sha256sum) > "$MANIFEST"
  local_n=$(wc -l < "$MANIFEST" | tr -d ' ')
  on_host_in "$DATA_HOST" "cd '$DEST' && sha256sum -c --quiet -" < "$MANIFEST"
  remote_n=$(on_host "$DATA_HOST" "cd '$DEST' && find . -type f | wc -l" | tr -d ' ')
  echo "local files $local_n, remote files $remote_n, all checksums match"
  [ "$local_n" = "$remote_n" ] || { echo "file count differs" >&2; exit 1; }
  log "integrity verified: $local_n files"
fi

step "d. per-copy properties (hats_status=$STATUS, hats_service_url=$PUBLIC/<table>)"
on_host_in "$DATA_HOST" "python3 - '$DEST' '$CATALOG' '$STATUS' '$PUBLIC'" <<< "$STAMP_PY"

STABLE_SWITCHED=0; LINK_CHANGED=0
if [ "$LAYOUT" = webtree ]; then
  step "e. symlink $LINK_PATH -> $DEST_ON_WEB${VERSION:+ and $STABLE -> ${COLLECTION}_$VERSION}"
  if [ -n "$VERSION" ]; then
    # the state is read again: the copy may have taken hours, and a changed stable path is not overwritten
    probe_stable
    case "$STABLE_STATE" in
      absent|symlink) ;;
      *) echo "$DATA_HOST:$STABLE changed during the copy and is no longer a symlink or absent; the copy is at $DEST" \
              "and nothing served changed" >&2; exit 1 ;;
    esac
  fi
  rc=0; PREV=$(on_host "$WEB_HOST" "if [ -L '$LINK_PATH' ]; then readlink '$LINK_PATH'; fi") || rc=$?
  [ "$rc" -eq 0 ] || { echo "cannot read the web link (exit $rc); nothing served changed" >&2; exit 1; }
  if [ "${LINK%/*}" != "$LINK" ]; then   # a nested link (group/name): its group directory must exist in the web tree
    PARENT="$HATS_PUBLISH_WEB_ROOT/${LINK%/*}"
    on_host "$WEB_HOST" "[ -d '$PARENT' ] || { mkdir -p -m 2775 '$PARENT'${WEB_GROUP:+ && chgrp '$WEB_GROUP' '$PARENT'}; }"
  fi
  on_host "$WEB_HOST" "test -d '$DEST_ON_WEB' && ln -sfn '$DEST_ON_WEB' '$LINK_PATH' && ls -l '$LINK_PATH'"
  [ "$PREV" = "$DEST_ON_WEB" ] || LINK_CHANGED=1
else
  step "e. link $LINK_PATH -> $LINK_TARGET"
  probe_flat   # read again: the copy may have taken hours
  [ "$D_STATE" = collection ] || { echo "$DATA_HOST:$DEST is no longer a collection directory ($D_STATE $D_WHY); the link is not changed" >&2; exit 1; }
  case "$L_STATE" in
    absent) PREV="" ;;
    symlink) PREV="$L_LINK" ;;
    *) echo "$LINK_PATH changed during the copy and is not a symlink; nothing served changed" >&2; exit 1 ;;
  esac
  if [ "$L_STATE" = symlink ] && [ "$L_REAL" = "$DEST_REAL" ]; then
    echo "$LINK_PATH -> $L_LINK: already this copy"
  else
    set_publink "$LINK_TARGET" || { echo "creating the link failed; nothing served changed" >&2; exit 1; }
    LINK_CHANGED=1
    [ "$L_STATE" != symlink ] || RETIRE="$L_REAL"
  fi
fi
revert() {   # point the public name (and the stable path) back to where they pointed before this run
  if [ "$STABLE_SWITCHED" -eq 1 ]; then
    if [ "$STABLE_STATE" = "symlink" ]; then switch_stable "$STABLE_LINK" >&2 && echo "stable path pointed back to $STABLE_LINK" >&2
    else switch_stable "" >&2 && echo "stable path removed (there was none before)" >&2; fi
  fi
  if [ "$LINK_CHANGED" -eq 0 ]; then
    echo "the link already pointed at this copy before the run: left as is" >&2
  elif [ "$LAYOUT" = published ]; then
    if [ -n "$PREV" ]; then set_publink "$PREV" >&2 && echo "link pointed back to $PREV" >&2
    else set_publink "" >&2 && echo "link removed (there was none before)" >&2; fi
  elif [ -n "$PREV" ]; then
    on_host "$WEB_HOST" "ln -sfn '$PREV' '$LINK_PATH'" && echo "symlink pointed back to $PREV" >&2
  else
    on_host "$WEB_HOST" "rm -f '$LINK_PATH'" && echo "symlink removed (there was none before)" >&2
  fi
  log "public check failed after the symlink step"
}
if [ "$LAYOUT" = webtree ] && [ -n "$VERSION" ]; then
  if [ "$STABLE_STATE" = "symlink" ] && [ "$STABLE_TARGET" = "$DEST_REAL" ]; then
    echo "$DATA_HOST:$STABLE already points at this version"
  else
    STABLE_SWITCHED=1
    switch_stable "${COLLECTION}_$VERSION" || { echo "switching the stable path failed" >&2; revert; exit 1; }
    if [ "$STABLE_STATE" = "symlink" ]; then RETIRE="$STABLE_TARGET"; fi
  fi
fi

step "f. public check"
public_check || { revert; exit 1; }

step "g. autoindex description"
remote_bak=0; [ "$LAYOUT" = published ] || remote_bak=1   # no extra file in the served directory
htaccess_step "$WEB_HOST" "$remote_bak" || { echo "the .htaccess step failed; the catalog is served, its description is not set" >&2; exit 1; }
log "published at $PUBLIC"
echo
echo "published: $PUBLIC"
if [ "$LAYOUT" = webtree ] && [ -n "$VERSION" ]; then
  echo "stable path: $DATA_HOST:$STABLE -> ${COLLECTION}_$VERSION"
fi
if [ -n "$RETIRE" ] && [ "$RETIRE" != "$DEST_REAL" ]; then
  echo "previous copy kept on disk: $DATA_HOST:$RETIRE (retire it later; reference/publishing.md \"Retiring a previous version\")"
fi
if [ "$LAYOUT" = webtree ] && [ -n "$PREV" ] && [ "$PREV" != "$DEST_ON_WEB" ]; then echo "the web link pointed at $PREV before this run"; fi
