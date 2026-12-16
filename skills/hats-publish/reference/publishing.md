# Hosting, the site page and the registry

## Hosting targets

Targets are keys in `[hosting].targets`; the first one is the primary copy (`hats_status` main), the others are
mirrors. Each target has a publish script and its variables are defined in `CONFIG.md`.

| Target | Script | What it does |
|---|---|---|
| `web` (public web host) | `publish_web.sh` | rsync to the catalog store (optionally in parallel streams), set the group, checksum manifest check, per-table properties, public symlink, public open test (the symlink is reverted on failure), autoindex description |
| `mirror` (institution mirror) | `publish_mirror.sh` | rsync into the mirror tree, set the group, checksum manifest check, per-table properties, re-run `verify_structure.py` on the copy (results in `verify_results_mirror.csv`) |
| partner object storage | hand-off | see "Partner buckets" |

Both scripts take `--check` to report what would change without writing (including what the destination already
holds), and require `--yes` to write. With `[hosting].publish_when_verified = true` (the default) the procedure runs
the check and then `--yes` on every target as soon as the structural and value-level verification end without a
FAIL, and reports both afterwards; it asks first only in the cases listed in step 8 of `SKILL.md` (a failed check,
files to replace, a served name without a new version label, a script error). With `false` it shows the check and
waits for approval. The page and registry pull requests always wait for the user. A destination that holds files the build does not have stops the script before anything is written;
`--replace` deletes those files instead (a rebuilt collection replacing an older copy). A destination that is not a
HATS collection (a top-level symlink, or a top-level directory that is neither a HATS table nor part of the build:
a working directory with raw files or a build tree) stops the script also with `--replace`. A transport failure
during `--check` is an error, not an empty preview. Data files are byte-identical across copies; only the property
files differ, in `hats_status`, `hats_service_url` (each table's own directory URL on that copy) and the relative
`hats_primary_table_url`.

Before the first write, and in `--check`, both scripts compare the free space of the destination filesystem (the
deepest existing directory above the destination; on the data host for `web`) with 1.2 × the size of the build
plus the reserve `HATS_PUBLISH_MIN_FREE_GB` (default 5000 GB). When it does not fit the script stops with nothing
written, or, with `HATS_PUBLISH_WAIT_FOR_SPACE_MIN` set, polls every 10 minutes for up to that many minutes. A
failed free-space probe is an error, never "enough space".

### Layouts

`HATS_PUBLISH_WEB_LAYOUT` selects how the web host serves catalogs.

**`published` (default; data.lsdb.io).** One flat store: the copy goes to `<HATS_PUBLISH_WEB_DATA_ROOT>/<collection>`,
or `<collection>_<version>` with `[hosting].version`. The web server maps `<HATS_PUBLISH_WEB_URL>` to the published
directory (`HATS_PUBLISH_WEB_PUBLISHED_DIR`, default `<store>/published`), so making a collection public means one
relative symlink there: `<name> -> ../<collection>[_<version>]`, created or re-pointed atomically (a new link renamed
over the old one) after the copy, the checksums and the property stamping. `<name>` is `[hosting].web_link_name`,
else `[names].public_name`, and must be a top-level name. The store, the links and `.htaccess` are on one host and
one filesystem; the relative links require the server to see the store and the published directory in the same
relative positions. The catalog must be readable by everyone (the copy is written with mode 2775/664).

A served copy is never written into. Before writing, the script lists every link in the published directory that
resolves to the destination:

| Destination | What `--yes` does |
|---|---|
| absent | copies, then creates or re-points the link; a previous target stays on disk and is printed as the copy to retire |
| exists, not served (a pre-pushed or interrupted copy) | the existing-destination rules above; rsync skips files already in place |
| served, data files equal to the build | no copy: re-stamps property files that differ, checks the link, the public URL and `.htaccess` (a repeated run is a no-op) |
| served, data files differ or extra files | stops; nothing is written. Set `[hosting].version`: the copy goes to `<collection>_<version>` beside the served one and the link is switched after the checks |
| not a HATS collection | stops, also with `--replace` |

So a re-publish under an existing name takes a new `[hosting].version`; the old directory stays served until the
switch and is retired later. An unversioned re-import into a served copy is refused rather than overwritten file by
file.

**`webtree`.** The copy goes to `<HATS_PUBLISH_WEB_DATA_ROOT>/<survey>/<collection>[_<version>]` on the data host; the
public URL is an absolute symlink `<HATS_PUBLISH_WEB_ROOT>/<name>` on a separate web host, pointing at the copy as
seen from there; `<name>` may be nested in a group directory (`wise/allwise`). With `[hosting].version`, the stable
path `<root>/<survey>/<collection>` is a relative symlink to the versioned directory, switched only after the copy,
the checksums, the property stamping and the public open test succeeded; a failed open test reverts the web link
and the stable symlink. An empty `version` writes at the stable path itself, which on a re-import overwrites the
served copy file by file.

`--check` and `--yes` read the stable path (on the data host for `web`, locally for `mirror`, which uses the same
versioned scheme under `<HATS_PUBLISH_MIRROR_ROOT>/<[hosting].mirror_path>`) before anything is written:

| Stable path | What the script does |
|---|---|
| absent | copies, then creates the symlink |
| a symlink | prints its target; copies, then re-points it; the previous target stays on disk and is printed as the copy to retire later |
| a real directory holding a collection (a legacy unversioned copy) | stops with exit 1 and prints the command that renames it to `<collection>_<label>` (label from its `hats_creation_date`, else its modification date) and leaves a symlink in its place, which keeps it served; run it, then run the script again. The scripts never rename or delete a served copy |
| a directory that is not a collection | stops; for the mirror, set `[hosting].mirror_path` to a free path (the page URL follows it) |
| the versioned directory exists already | a resumed or repeated push of the same version: the existing-destination rules above apply (extras listed, `--replace` deletes them) |

Both layouts also refuse to write when `[run].reimport_from` or the local collection resolves to the destination or
lies inside it, and the unversioned webtree layout refuses a stable path that is already a symlink (it would write
into the served version).

### Web host details

The directory listing uses Apache's `AddDescription "<text>" <name> <name>/` lines in `.htaccess` (the published
directory, or the web root for `webtree`). Apache takes the **first** matching line and matches names as prefixes,
so a specific entry must come before any shorter entry that is a prefix of it, and the script inserts it there; an
entry that already exists for the same name is replaced in place. The description is escaped for Apache (quotes,
control characters). The file may belong to another user and be only group-writable, so it is rewritten in place,
never renamed: the script saves the current content to `htaccess.<UTC time>.bak` in the work directory, writes,
reads the file back (restoring it on a mismatch), and checks that `<HATS_PUBLISH_WEB_URL>/` still answers 200; a
malformed line breaks every URL under the listing, so when the listing stopped answering after the change, the
previous content is written back.

After a new link the server can answer 404 for files below it for a few seconds: the public check retries
`collection.properties` and the lsdb open test for up to `HATS_PUBLISH_PUBLIC_WAIT_S` seconds (default 60) before it
reverts the link.

### Parallel copy

One rsync stream moves a few hundred GB slowly. `HATS_PUBLISH_RSYNC_STREAMS=N` splits the files of the build into N
lists of about equal size (largest files first, dealt out in turn), runs one `rsync --files-from` per list, starts
the logins 0.5 s apart (sshd drops connections when many are unauthenticated at once, `MaxStartups`), and checks
every exit code; then the checksum manifest is verified as with one stream. With `--replace`, extra files are deleted
first by one rsync pass that moves no data. A failed stream stops the script before anything is served; running
`--yes` again copies only what is missing. Start with about 8 streams and raise the number while the total rate still grows.

### Logins from the build machine

The publish script runs on the build machine and logs in to the data host with ssh in batch mode: test it first
(`CONFIG.md`, "Access you need"). When that login works only through a forwarded SSH agent (the agent of a laptop
that started the session), it works only while that session lasts. Start every login while the agent is present:
run `publish_web.sh --yes` in the forwarded session, with all parallel streams starting together at the beginning of
the copy. An established ssh connection keeps running after the agent leaves, but a stream that fails later cannot
log in again: re-run the script (it resumes) from a session with the agent, or give the build machine its own key
on the data host. A script fed to a remote shell on stdin (`ssh host 'bash -s' < script`) must give its own ssh
calls no stdin (`ssh -n`, or `< /dev/null`), or the first one reads the rest of the script; `publish_web.sh` does.

### A copy that is already on the data host

When the data host pulled the copy itself, or somebody copied it by hand, no special mode is needed. Put it at the
destination that `publish_web.sh --check` prints, keep the modification times (`rsync -t`), and run
`publish_web.sh --yes` on the build machine: rsync finds nothing to transfer, and the checksums, the property stamping,
the link and the open test run as usual. The script needs the build and a login to the data host on one machine, and it
refuses a build that is the destination itself.

### A mirror on the filesystem of the build

Hard links save the copy time and the space. Before `publish_mirror.sh`, with GNU `cp`:

```bash
cp -al <build_root>/<collection> <destination>      # the destination that publish_mirror.sh --check prints
find <destination> -type f ! -path '*/dataset/Norder=*' \
  -exec sh -c 'for f; do cp -p "$f" "$f.copy" && mv -f "$f.copy" "$f"; done' sh {} +
publish_mirror.sh --check && publish_mirror.sh --yes
```

The `find` line is required. It turns everything except the data files into real copies: `publish_mirror.sh` edits
`hats.properties` in place, and through a hard link that would change the build too. With shared data files the
checksum step compares each file with itself, the free-space check still asks for a full copy, a group or mode change
reaches the build, and the data files of the build must never be edited in place afterwards.

### Partner buckets

For catalogs hosted by a partner (object storage at a data centre), hand over: the collection directory with its
checksum manifest, the README, the intended public name, the `hats_service_url` the partner will serve, and the
page entry text. Ask the partner for the final URL and record it in `[registry].mirrors` (informational) and on the page.

### Fan-out after a re-import

Every copy of a catalog must be refreshed after a re-import: the web store, the mirror, and any further internal or
partner copies listed in `[registry].mirrors`. A copy left on the old version serves other rows, columns or encodings
under the same name. Write one checklist line per target in `NOTES.md` (target, path or URL, `hats_status` word,
date refreshed, verification result) and close the run only when every line is ticked. `hats_status` is `main` on
the primary copy and `mirror` on every other copy, and `hats_service_url` is each copy's own URL; the publish scripts
set both, and a copy made by hand or by a partner needs them set by hand. Users address the public name (web) and
the stable path (mirror), never a versioned directory; refreshing a copy means publishing the new version beside the
old one and switching the link, never editing the served directory.

## The data.lsdb.io page

Repository: https://github.com/astronomy-commons/data.lsdb.io (`data/README.md` has the `catalog.json` schema,
`README.md` the expose-on-host steps, `scripts/README.md` the maintenance scripts).

`make_site_entry.py` writes `data/<Group>/<Name>/catalog.json` from `[site]`, renders `point_density.webp` from
the local collection with the repository's own plotting call, fills `metadata` from the local properties, runs
`scripts/update_index.py` (never edit `data/catalogs.json` by hand), and stages the files on a branch named after
the page `id` (a new branch starts from the fetched remote default branch, e.g. `origin/main`, not from the clone's
current branch; without a remote, from HEAD). `--worktree <path>` creates that branch in a separate git worktree
instead, for a clone that has other work checked out. An existing entry is merged, not replaced: keys the script
does not produce (column mean maps, extra URLs, notes) are kept, and the changed keys are listed. Two exceptions:
`skip_connectivity_check`, the flag of a placeholder page, is removed because the entry now has `urls.collection`,
and `[site].notes = []` removes the page's notes (leaving the key out keeps them; a list of notes replaces them).
Keys follow the order `id, label, name, description, urls, other_urls, notes, metadata, badges`; a merged entry
keeps its own order and new keys go to their place in it. `other_urls` items without a URL are left out; the mirror
URL is written only when the mirror copy exists. An id that differs from the existing page's is reported and the
page's id is kept. Every URL of the entry is then probed and reported as ok or not reachable (a warning: the
collection URL answers only after `publish_web.sh`). The commit message is the user's; the pull request is the
user's; nothing is pushed by the skill.

Several entries in one pull request: run the script once per entry with the same `--branch` (and `--worktree`) and
commit after each one. It refuses a clone with uncommitted changes, including the files it staged for the entry before.

Conventions seen across the existing entries:

- `label` is `Group/Name`; the group is the survey family, the name the release and, when several hosts serve the
  same catalog, the host in parentheses, for example `Gaia/Gaia DR3 (US-West, HTTP)`.
- `urls.collection` points at the **collection root** (astronomy-commons/data.lsdb.io#9), not the bare catalog.
- `badges`: region (`US-West`, `US-East`, `Europe`, `South America`) and protocol (`HTTP`, `S3`); others exist
  for special cases.
- `other_urls` labels in use: Official release, Column descriptions, Research paper, How to cite, Community forum
  post, Jira ticket, pipeline links.
- `notes`: `info` or `warning` banners with a title and HTML content, for example an outage or an acknowledgment.
  When a new version replaces a public catalog, add an `info` note titled `Updated <date>` with what changed and, when
  they differ, the row counts before and after.
- `id` is permanent: lowercase letters, digits and underscores.

Merging the pull request does not deploy the site: publishing a GitHub release of the repository does (repository
README, "Deployment"). Whoever maintains the site creates the release from `main`; the server picks it up within a
few minutes, and the release workflow itself can start minutes late. `<site>/VERSION` shows the commit that is live:
check it before announcing the page.

## The import archive

The data.lsdb.io repository keeps the import notebooks and scripts of every catalog under `imports/`, with a row
added **at the top** of `imports/README.md`. Ask the user for every import whether to archive it (step 7 of
`SKILL.md`); on a yes, add `catalog.toml`, the scripts used and the executed verification notebook in the same pull
request.

## The registry

https://registry.lsdb.io is a VO registry; its resource files live in
https://github.com/astronomy-commons/registry.lsdb.io and are **generated from the data.lsdb.io `data/` tree** by
that repository's `scripts/from_catalogs_json.py` (identifier `<authority>/<id>`, where the authority is
`[registry].authority` in `catalog.toml` and must match what the generator assigns; one XML per page `id`; URLs must
be on a host the generator knows). `registry_entry.py` refuses to run unless the site clone is clean and at
`origin/main` (a stale clone would make the generator retire catalogs; `--allow-dirty` overrides with a warning),
runs the generator for this catalog on a scratch copy, stages only this catalog's XML on a branch in the registry
clone, fails when the XML was not rendered, and shows the staged diff; the pull request is the user's. Set
`[properties].creator_did` to the same identifier so the catalog and its registry record agree.

## Retiring a previous version

Keep the old copy until the page and the registry point at the new one and users have had a notice period. Then
remove the previous directory, the one the publish script printed as "previous copy kept on disk" (on each target),
and update the page notes. The public link and the stable symlink are never removed: they already point at the new
version. Check that nothing else points at the old directory (another link in the published directory, a mirror,
`[run].reimport_from` of a run still in progress) before deleting it. In the unversioned webtree layout there is no
old copy left to remove: the push overwrote it.

## Retiring a catalog

When a catalog is withdrawn with no replacement at the same name:

1. Add a `warning` banner to the page `notes` with the retirement date and the replacement, if any; deploy it and
   keep it up for at least two weeks.
2. Remove the public symlink (published directory or web tree) and its `AddDescription` line in `.htaccess`; check
   that the listing still loads.
3. Delete the copies on every target: the web data store, the mirror, and every copy in `[registry].mirrors`
   (partners delete their own; record their confirmation).
4. Remove the page entry from the data.lsdb.io `data/` tree (`scripts/update_index.py`) and regenerate the registry;
   the generator marks the missing resource deleted. Its identifier cannot be reused.
5. Keep a tombstone note in the import archive (`imports/README.md`): the catalog, the date, the reason, the
   replacement, and where the import notebooks stay archived.
