#!/usr/bin/env python
"""make_site_entry.py — stage the data.lsdb.io page for a published collection (no commit, no push).

Usage:
    make_site_entry.py --config catalog.toml [--collection PATH] [--repo DIR] [--branch NAME]
                       [--no-branch | --worktree PATH] [--no-density-map] [--no-url-check]

In a clone of astronomy-commons/data.lsdb.io (HATS_PUBLISH_SITE_REPO or --repo) this script:
  1. refuses to run if tracked files have uncommitted changes (with --worktree: in the worktree);
  2. creates or switches to a branch named after the catalog id (unless --no-branch). A new branch starts from the
     remote's default branch after a fetch (origin/main, or what origin/HEAD names; the first remote when there is no
     origin), never from whatever branch the clone happens to be on; only a clone without a remote branches from the
     current HEAD. The base used is printed. --worktree PATH creates the branch in a new git worktree at PATH (or
     reuses one there that is on the branch) and leaves the clone's own checkout alone; the new branch has no
     upstream, as in place;
  3. writes data/<Group>/<Name>/catalog.json from [site] in catalog.toml, with the public URLs from the site
     variables and the metadata block computed from the LOCAL collection (not fetched from the URL). An existing
     entry is deep-merged: the keys this script produces are updated, every other key (extra URLs, mean maps,
     notes, anything added by hand) is kept; empty values in catalog.toml (no other_urls, no description) never
     erase existing ones. Exceptions: [site].notes = [] removes the page's notes (an absent key keeps them), and
     skip_connectivity_check (a placeholder's flag) is removed because the entry now has urls.collection. Keys are
     written in the order id, label, name, description, urls, other_urls, notes, metadata, badges, then any others;
     a merged entry keeps its own order and gets new keys at that position. A summary of the changed keys is printed;
     other_urls items without a url are left out; the mirror URL (HATS_PUBLISH_MIRROR_URL_KEY) is written only when
     the mirror copy exists (under HATS_PUBLISH_MIRROR_ROOT on this machine, or answering over HTTP);
  4. renders data/<Group>/<Name>/point_density.webp from the local collection with the same call the repository's
     own script uses;
  5. runs scripts/update_index.py (data/catalogs.json and data/rubinCatalogs.json are generated, never
     hand-edited);
  6. checks every URL of the entry (HTTP, 10 s timeout; collection URLs through their collection.properties) and
     reports each as ok or not reachable: a warning, never a failure (the collection URL is 404 until published);
  7. stages the entry, the density map and whichever index files the index script changed, and prints
     `git status --short`. The commit message is the user's.
Rewriting an existing entry keeps its `id` (ids are permanent).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _common import check_versions, load_config, read_properties, runlog, site_env  # noqa: E402


def slug(label: str) -> str:
    """Directory name of a site label (copy of the repository's rule)."""
    return label.replace(" ", "_").replace("≥", "gte")


def human_size(kib: int) -> str:
    """sizeOnDisk exactly as the site's own metadata script writes it: human_readable.file_size(bytes, binary=True)."""
    nbytes = int(kib) * 1024
    try:
        import human_readable

        return human_readable.file_size(nbytes, binary=True)
    except ImportError:   # the same rule, for environments without the package
        if nbytes == 1:
            return "1 Byte"
        if nbytes < 1024:
            return f"{nbytes} Bytes"
        for i, suffix in enumerate((" KiB", " MiB", " GiB", " TiB", " PiB", " EiB", " ZiB", " YiB")):
            unit = 1024 ** (i + 2)
            if nbytes < unit:
                break
        return f"{1024 * float(nbytes) / unit:.1f}{suffix}"


def _empty(value) -> bool:
    return value in ("", None, [], {})


def deep_merge(existing: dict, produced: dict) -> dict:
    """existing updated with produced: nested dicts merged key by key, other values replaced, and empty produced
    values written only where the key is new, so that an unset field in catalog.toml never erases what the page
    already has."""
    out = dict(existing)
    for key, value in produced.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        elif not _empty(value) or key not in out:
            out[key] = value
    return out


def _flatten(d, prefix=""):
    for key, value in d.items():
        path = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(value, dict) and value:
            yield from _flatten(value, path)
        else:
            yield path, value


def change_summary(old: dict, new: dict) -> list[str]:
    a, b = dict(_flatten(old)), dict(_flatten(new))
    lines = [f"  + {k}" for k in sorted(b.keys() - a.keys())]
    lines += [f"  ~ {k}: {a[k]!r} -> {b[k]!r}" if not isinstance(b[k], list) else f"  ~ {k} (list changed)"
              for k in sorted(a.keys() & b.keys()) if a[k] != b[k]]
    lines += [f"  - {k}" for k in sorted(a.keys() - b.keys())]
    kept = sorted(k for k in a.keys() & b.keys() if a[k] == b[k])
    return lines + [f"  = {len(kept)} keys unchanged"]


def git(repo: Path, *args: str, check: bool = True) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=check).stdout.strip()


def branch_base(repo: Path) -> str:
    """The ref a new page branch starts from: <remote>/<default branch> after a fetch, or HEAD without a remote."""
    remotes = git(repo, "remote").split()
    if not remotes:
        return "HEAD"
    remote = "origin" if "origin" in remotes else remotes[0]
    fetched = subprocess.run(["git", "-C", str(repo), "fetch", "-q", remote], capture_output=True, text=True)
    if fetched.returncode:
        print(f"warning: git fetch {remote} failed ({fetched.stderr.strip()[:200]}); using the last fetched state")
    head = git(repo, "symbolic-ref", "-q", "--short", f"refs/remotes/{remote}/HEAD", check=False)
    for ref in ([head] if head else []) + [f"{remote}/main", f"{remote}/master"]:
        if git(repo, "rev-parse", "-q", "--verify", f"refs/remotes/{ref}", check=False):
            return ref
    raise SystemExit(f"remote {remote!r} has no default branch (no {remote}/HEAD, main or master): fetch it or pass --no-branch")


def badge_list(badges) -> list[dict]:
    """[site].badges as the page's [{"title": ...}] list; entries may be plain strings or { title = "..." } tables."""
    out = []
    for b in badges or []:
        if isinstance(b, str):
            if b.strip():
                out.append({"title": b.strip()})
        elif isinstance(b, dict) and str(b.get("title") or "").strip():
            out.append(dict(b))
        else:
            raise SystemExit(f"[site].badges: {b!r} is neither a string nor a table with a title")
    return out


def local_metadata(collection: Path, catalog_name: str) -> dict:
    import pyarrow.parquet as pq

    main = collection / catalog_name
    props = read_properties(main / "hats.properties")
    schema = pq.read_schema(main / "dataset" / "_common_metadata")
    healpix = props.get("hats_col_healpix", "_healpix_29")
    partitions = sum(1 for line in (main / "partition_info.csv").read_text().splitlines()[1:] if line.strip())
    return {
        "numRows": int(props["hats_nrows"]),
        "numColumns": len([n for n in schema.names if n != healpix]),
        "numPartitions": partitions,
        "sizeOnDisk": human_size(int(props.get("hats_estsize", 0))),
        "hatsBuilder": props.get("hats_builder", ""),
    }


def render_density_map(collection: Path, out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    from matplotlib.colors import LogNorm

    import hats

    cat = hats.read_hats(collection)
    if hasattr(cat, "main_catalog"):
        cat = cat.main_catalog
    fig, _ = hats.inspection.plot_density(cat, edgecolors="face", norm=LogNorm())
    fig.savefig(out, format="webp", bbox_inches="tight")


KEY_ORDER = ["id", "label", "name", "description", "urls", "other_urls", "notes", "metadata", "badges"]


def ordered(entry: dict, existing: dict) -> dict:
    """entry with its keys in the page order: a new entry in KEY_ORDER then any other keys; a merged entry keeps the
    existing page's order, and a key it did not have goes right after the last existing key that precedes it in
    KEY_ORDER (keys outside KEY_ORDER go last)."""
    if not existing:
        keys = [k for k in KEY_ORDER if k in entry] + [k for k in entry if k not in KEY_ORDER]
    else:
        keys = [k for k in existing if k in entry]
        for k in [k for k in KEY_ORDER if k in entry and k not in keys]:
            before = KEY_ORDER[:KEY_ORDER.index(k)]
            at = max([i + 1 for i, key in enumerate(keys) if key in before], default=0)
            keys.insert(at, k)
        keys += [k for k in entry if k not in keys]
    return {k: entry[k] for k in keys}


def url_status(url: str, timeout: float = 10.0) -> str:
    """'ok (HTTP 200)' or 'not reachable (...)' for one URL: HEAD, then GET when the server refuses HEAD."""
    import urllib.error
    import urllib.request

    last = ""
    for method in ("HEAD", "GET"):
        req = urllib.request.Request(url, method=method, headers={"User-Agent": "hats-publish-site-entry"})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return f"ok (HTTP {r.status})"
        except urllib.error.HTTPError as exc:
            last = f"HTTP {exc.code}"
            if exc.code not in (403, 405, 501):
                break
        except Exception as exc:  # noqa: BLE001 - any transport error is a "not reachable" warning
            last = type(exc).__name__ + (f": {exc.reason}" if hasattr(exc, "reason") else "")
            break
    return f"not reachable ({last})"


def entry_urls(entry: dict, collection_keys: set[str]) -> list[tuple[str, str]]:
    """(label, URL to probe) for every http(s) URL of an entry; collection URLs are probed at collection.properties."""
    out = []
    for key, value in (entry.get("urls") or {}).items():
        if isinstance(value, str) and value.startswith(("http://", "https://")):
            probe = value.rstrip("/") + "/collection.properties" if key in collection_keys else value
            out.append((f"urls.{key}", probe))
    for item in entry.get("other_urls") or []:
        if isinstance(item, dict) and str(item.get("url") or "").startswith(("http://", "https://")):
            out.append((f"other_urls[{item.get('label', '')}]", item["url"]))
    return out


def open_worktree(repo: Path, path: Path, branch: str) -> Path:
    """A git worktree of repo at path on branch: reused when it is already there on that branch, else created (a new
    branch from the remote default branch, without upstream)."""
    if path.exists():
        current = git(path, "branch", "--show-current", check=False)
        if current != branch:
            raise SystemExit(f"{path} exists and is not a worktree on branch {branch!r} (it is on {current or 'nothing'})")
        print(f"worktree {path} on branch {branch} (reused)")
        return path
    if git(repo, "branch", "--list", branch):
        git(repo, "worktree", "add", "-q", str(path), branch)
        print(f"worktree {path} on branch {branch} (existing branch)")
    else:
        base = branch_base(repo)
        git(repo, "worktree", "add", "-q", "--no-track", "-b", branch, str(path), base)
        print(f"worktree {path} on branch {branch} (new, from {base})")
    git(path, "branch", "--unset-upstream", check=False)
    return path


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="catalog.toml")
    ap.add_argument("--collection", help="local collection path (default: the build path from catalog.toml)")
    ap.add_argument("--repo", help="data.lsdb.io clone (default: $HATS_PUBLISH_SITE_REPO or ./data.lsdb.io)")
    ap.add_argument("--branch", help="branch name (default: the catalog id)")
    where = ap.add_mutually_exclusive_group()
    where.add_argument("--no-branch", action="store_true", help="stay on the current branch")
    where.add_argument("--worktree", metavar="PATH",
                       help="create (or reuse) a git worktree at PATH on the branch instead of switching the clone")
    ap.add_argument("--no-density-map", action="store_true")
    ap.add_argument("--no-url-check", action="store_true", help="do not probe the URLs of the entry")
    a = ap.parse_args(argv)

    cfg = load_config(a.config)
    check_versions(cfg, warn_newer=False)
    env = site_env()
    site = cfg["site"]
    for key in ("group", "name", "id"):
        if not site.get(key):
            raise SystemExit(f"[site].{key} is required")
    web_url = env.get("HATS_PUBLISH_WEB_URL")
    if not web_url:
        raise SystemExit("HATS_PUBLISH_WEB_URL is required to build the collection URL (see CONFIG.md)")

    repo = Path(a.repo or env.get("HATS_PUBLISH_SITE_REPO") or Path.cwd() / "data.lsdb.io").expanduser().resolve()
    if not (repo / "data" / "README.md").exists() or not (repo / "scripts" / "update_index.py").exists():
        raise SystemExit(f"{repo} does not look like a data.lsdb.io clone")
    branch = a.branch or site["id"]
    if a.worktree:
        repo = open_worktree(repo, Path(a.worktree).expanduser().resolve(), branch)
    if git(repo, "status", "--porcelain", "--untracked-files=no"):
        raise SystemExit(f"{repo} has uncommitted changes to tracked files; commit or stash them first")
    if not a.no_branch and not a.worktree:
        current = git(repo, "branch", "--show-current") or "detached HEAD"
        if current == branch:
            print(f"on branch {branch} (already checked out)")
        elif git(repo, "branch", "--list", branch):
            git(repo, "checkout", "-q", branch)
            print(f"on branch {branch} (existing branch; was on {current})")
        else:
            base = branch_base(repo)
            git(repo, "checkout", "-q", "--no-track", "-b", branch, base)
            print(f"on branch {branch} (new, from {base}" + (f" = {current}" if base == "HEAD" else "") + ")")

    collection = Path(a.collection).resolve() if a.collection else cfg.collection_path
    if not (collection / "collection.properties").exists():
        raise SystemExit(f"not a collection: {collection}")
    catalog_name = cfg["names"]["catalog"]
    link = cfg["hosting"].get("web_link_name") or cfg["names"].get("public_name") or cfg["names"]["collection"]
    targets = list(cfg["hosting"].get("targets") or [])

    label = f"{site['group']}/{site['name']}"
    entry_dir = repo / "data" / slug(site["group"]) / slug(site["name"])
    entry_dir.mkdir(parents=True, exist_ok=True)
    entry_file = entry_dir / "catalog.json"
    existing = json.loads(entry_file.read_text()) if entry_file.exists() else {}
    rel_dir = entry_dir.relative_to(repo).as_posix()

    urls = {"collection": f"{web_url.rstrip('/')}/{link}"}
    mirror_key = env.get("HATS_PUBLISH_MIRROR_URL_KEY") or "mirror_catalog"
    mirror_url = env.get("HATS_PUBLISH_MIRROR_URL")
    if mirror_url and "mirror" in targets:
        # the path publish_mirror.sh copies to; written only when a copy is really there (never a guessed URL)
        candidate = f"{mirror_url.rstrip('/')}/{cfg.mirror_relpath}"
        root = env.get("HATS_PUBLISH_MIRROR_ROOT")
        on_disk = bool(root) and (Path(root) / cfg.mirror_relpath / "collection.properties").exists()
        if on_disk or url_status(candidate + "/collection.properties").startswith("ok"):
            urls[mirror_key] = candidate
        else:
            print(f"mirror URL not written: no copy at {candidate} (run publish_mirror.sh first, then this script again)")
    urls["point_density_map"] = f"{rel_dir}/point_density.webp"

    produced = {
        "id": existing.get("id") or site["id"],
        "label": label,
        "name": site.get("display_name") or site["name"],
        "description": site.get("description", ""),
        "urls": urls,
        "metadata": local_metadata(collection, catalog_name),
        "other_urls": [u for u in site.get("other_urls", []) if str(u.get("url") or "").strip()],
        "badges": badge_list(site.get("badges")),
    }
    raw_notes = site.get("notes")   # absent: keep the page's notes; []: no notes; entries: replace the page's notes
    notes = [n for n in (raw_notes or []) if n.get("title") or n.get("content")]
    if notes:
        produced["notes"] = notes
    if existing.get("id") and existing["id"] != site["id"]:
        print(f"WARNING: the page already has the id {existing['id']!r}; ids are permanent, so it is kept. [site].id in "
              f"catalog.toml says {site['id']!r}: set it to {existing['id']!r} (the registry identifier follows the id).")
    entry = deep_merge(existing, produced)
    if raw_notes == [] and "notes" in entry:
        del entry["notes"]
        print("[site].notes = []: the page's notes removed")
    if "skip_connectivity_check" in entry:
        del entry["skip_connectivity_check"]
        print("skip_connectivity_check removed: the entry now has urls.collection")
    entry = ordered(entry, existing)
    entry_file.write_text(json.dumps(entry, indent=2, ensure_ascii=False) + "\n")
    print(f"wrote {entry_file.relative_to(repo)}" + (" (merged into the existing entry)" if existing else " (new entry)"))
    if existing:
        print("changes to the existing entry:")
        print("\n".join(change_summary(existing, entry)))

    staged = [entry_file]
    if not a.no_density_map:
        webp = entry_dir / "point_density.webp"
        render_density_map(collection, webp)
        print(f"wrote {webp.relative_to(repo)}")
        staged.append(webp)

    subprocess.run([sys.executable, "scripts/update_index.py"], cwd=repo, check=True)
    if not a.no_url_check:
        print("URL check (warnings only; the collection URL answers only once the copy is published):")
        for name, url in entry_urls(entry, {"collection", "catalog", "margin_catalog", mirror_key}):
            print(f"  {name}: {url} -> {url_status(url)}")
    for index in ("catalogs.json", "rubinCatalogs.json"):   # both are rewritten by the index script
        rel = f"data/{index}"
        if (repo / rel).exists() and git(repo, "status", "--porcelain", "--", rel):
            staged.append(repo / rel)
    git(repo, "add", *[str(p.relative_to(repo)) for p in staged])
    print(git(repo, "status", "--short"))
    print(f"\nstaged in {repo}, not committed: the commit message is yours. After the pull request is merged, a GitHub "
          "release deploys the site (merging alone does not); <site>/VERSION shows the commit that is live, and the "
          "release workflow can start a few minutes late.")
    runlog(cfg, "event", "register", "site entry staged", label=label, branch=branch, collection_url=urls["collection"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
