#!/usr/bin/env python3
"""Build an owned Handset catalog feed from upstream release sources.

Reads `catalog-pipeline/sources.json`, resolves the latest APK release from each upstream
host, and writes Handset HS1 catalog partitions:

    apps.json                 flat JSON catalog
    index.json                shard metadata
    catalog/<pp>.hs1          gzip-compressed HS1 catalog partitions
    versions/<pp>.json        id -> latest version partitions
    releases/<aa>/<bb>.json   per-repo release buckets
    detail/<aa>/<bb>.json     descriptions / screenshots / sites
    catalog-manifest.json     generation metadata

Usage:
    GITHUB_TOKEN=... python3 catalog-pipeline/build_catalog.py --out dist
    python3 catalog-pipeline/build_catalog.py --self-test
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import json
import os
import re
import shutil
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import nullforge

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = Path(__file__).resolve().parent

MAGIC = b"HS1\n"
SCHEMA = 1
FORMAT = "HS1"
COLUMNS = [
    "id", "name", "icon", "category", "author",
    "packageName", "repo", "version", "size", "platform",
    "downloadUrl", "releaseKeyword",
]
PLATFORMS = ["Android", "Windows", "Linux", "iOS", "Web"]
REPO = os.environ.get("HANDSET_REPO", "sunraku-dev7/handset-store")
USER_AGENT = f"handset-catalog/1.0 (+https://github.com/{REPO})"
ABI_SCORE = [
    ("universal", 50),
    ("arm64-v8a", 40),
    ("armeabi-v7a", 30),
    ("x86_64", 20),
    ("x86", 10),
]
REJECT_TOKENS = (".idsig", ".sha256", ".sig", ".asc", ".zip", "debug")


# ---------------------------------------------------------------------------
# Hashing / HS1 encoding
# ---------------------------------------------------------------------------

def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def part_of(key: str, part_bytes: int = 1) -> str:
    width = max(2, min(64, part_bytes * 2))
    return sha256_hex(key)[:width]


def shard_of(key: str) -> tuple[str, str]:
    digest = sha256_hex(key)
    return digest[:2], digest[2:4]


def encode_catalog(apps: list[dict]) -> bytes:
    records = [
        {
            "id": app["id"],
            "name": app["name"],
            "icon": app["icon"],
            "category": app["category"],
            "author": app["author"],
            "packageName": app["package"],
            "repo": app["repo"],
            "version": app["version"],
            "size": app["size"],
            "platform": app["platform"],
            "downloadUrl": app["downloadUrl"],
            "releaseKeyword": app["releaseKeyword"],
        }
        for app in apps
    ]
    payload = json.dumps(records, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return MAGIC + gzip.compress(payload, compresslevel=9)


def encode_versions(pairs: list[tuple[str, str]]) -> bytes:
    mapping = {app_id: version for app_id, version in pairs}
    return json.dumps(mapping, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


# ---------------------------------------------------------------------------
# Decoder used by --self-test (matches CatalogDataPlane.kt)
# ---------------------------------------------------------------------------

def decode_catalog(blob: bytes) -> list[dict]:
    if blob.startswith(MAGIC):
        raw = gzip.decompress(blob[len(MAGIC):]).decode("utf-8")
    else:
        raw = blob.decode("utf-8")
    return json.loads(raw)


# ---------------------------------------------------------------------------
# Network
# ---------------------------------------------------------------------------

class Fetcher:
    def __init__(self, token: str | None, cache_dir: Path | None, ttl: int):
        self.token = token
        self.cache_dir = cache_dir
        self.ttl = ttl
        self.warnings: list[str] = []
        self._lock = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}

    def _lock_for(self, key: str) -> threading.Lock:
        with self._lock:
            lock = self._key_locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._key_locks[key] = lock
            return lock

    def _cache_path(self, key: str) -> Path | None:
        if not self.cache_dir:
            return None
        safe = re.sub(r"[^a-zA-Z0-9._-]", "_", key)
        return self.cache_dir / f"{safe}.json"

    def json(self, url: str, cache_key: str) -> object:
        with self._lock_for(cache_key):
            path = self._cache_path(cache_key)
            cached = None
            if path and path.exists():
                try:
                    cached = json.loads(path.read_text())
                except Exception:
                    cached = None
                if cached is not None and time.time() - path.stat().st_mtime < self.ttl:
                    return cached

            headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
            if self.token and "api.github.com" in url:
                headers["Authorization"] = f"Bearer {self.token}"
            request = urllib.request.Request(url, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=30) as response:
                    payload = json.loads(response.read())
                if path:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(json.dumps(payload))
                return payload
            except Exception as exc:  # noqa: BLE001 - network flakiness is expected
                with self._lock:
                    self.warnings.append(f"{url}: {exc}")
                    if cached is not None:
                        self.warnings.append(f"{url}: using stale cache")
                        return cached
                raise


def _keyword_matches(asset_name: str, keyword: str) -> bool:
    low = asset_name.lower()
    kw = keyword.lower().strip()
    if kw in ("", "apk", ".apk"):
        return True
    if "lite" not in kw and re.search(r"(?:^|[-_.])lite(?:[-_.]|$)", low):
        return False
    if low.startswith(kw):
        return True
    stem = kw.rstrip("-_")
    norm_kw = re.sub(r"[^a-z0-9]", "", stem)
    if len(norm_kw) >= 4:
        norm_low = re.sub(r"[^a-z0-9]", "", low)
        if "lite" not in norm_kw and f"{norm_kw}lite" in norm_low:
            return False
        return kw in low or norm_kw in norm_low
    if stem:
        return bool(re.search(rf"(?:^|[-_.]){re.escape(stem)}(?:[-_.]|$)", low))
    return kw in low


TAGGED_VERSION = re.compile(r"(?:^|[-_.])[vV](\d+(?:(?:\.|build)\d+)+)")
DOTTED_NUMBER = re.compile(r"\d+(?:(?:\.|build)\d+)+")


def asset_version(name: str) -> tuple[int, ...]:
    """Version numbers found in an asset name. Mirrors ReleaseAssetNames.version in the app."""
    stem = name.rsplit(".", 1)[0]
    tagged = TAGGED_VERSION.search(stem)
    found = tagged or DOTTED_NUMBER.search(stem)
    if not found:
        return ()
    return tuple(int(part) for part in re.split(r"\.|build", found.group(1 if tagged else 0)))


def pick_asset(assets: list[dict], keyword: str) -> dict | None:
    candidates = []
    for asset in assets:
        name = (asset.get("name") or "").lower()
        if not name.endswith(".apk"):
            continue
        if any(token in name for token in REJECT_TOKENS):
            continue
        candidates.append(asset)
    if not candidates:
        return None
    if keyword:
        kw = keyword.lower()
        hits = [a for a in candidates if _keyword_matches(a.get("name") or "", keyword)]
        if not hits:
            return None
        prefix_hits = [a for a in hits if (a.get("name") or "").lower().startswith(kw)]
        candidates = prefix_hits or hits

    # F-Droid flavors can ship under a different package name, so use the regular build when both exist.
    non_fdroid = [
        a for a in candidates
        if not any(flavor in (a.get("name") or "").lower() for flavor in ("fdroid", "huawei"))
    ]
    if non_fdroid:
        candidates = non_fdroid

    def score(asset: dict) -> int:
        name = (asset.get("name") or "").lower()
        base = 55
        if "universal" in name:
            base = 60
        else:
            for token, value in ABI_SCORE:
                if token in name:
                    base = value
                    break
        if "-legacy" in name or "_legacy" in name:
            base -= 25
        if "-lite" in name or "_lite" in name:
            base -= 15
        return base

    def rank(asset: dict) -> tuple:
        name = (asset.get("name") or "").lower()
        runs_on_phones = "x86" not in name or "universal" in name
        regular = not any(tag in name for tag in ("-legacy", "_legacy", "-lite", "_lite"))
        # One release can hold several versions of the same app, so the newest beats list order.
        return runs_on_phones, regular, asset_version(name), score(asset)

    return max(candidates, key=rank)


def normalize_version(tag: str, asset_name: str, updated_at: str = "") -> str:
    tag = (tag or "").strip()
    stem = re.sub(r"\.apk$", "", asset_name or "", flags=re.IGNORECASE)
    # Multi-app bundle releases (e.g., morphe-apps-v2026.12.19) carry per-app version in asset_name.
    if tag.lower().startswith("morphe-apps"):
        m_asset = re.search(r"-[vV](\d[\d.]*(?:\.prod\.\d+|-prod\.\d+)?)", stem)
        if m_asset:
            return m_asset.group(1).rstrip(".-")
        m_date = re.search(r"(\d{4}\.\d{2}\.\d{2})$", stem)
        if m_date:
            return m_date.group(1)
    # A date used as a tag (260820, 20261201) says nothing about the app; the file name does.
    if re.fullmatch(r"\d{6,8}(?:-\d+)?", tag):
        m_named = re.search(r"-[vV](\d+(?:\.\d+)+)", stem)
        if m_named:
            return m_named.group(1)
    if tag and tag.lower() not in ("latest", "all"):
        # Monorepo tag like "photos-v1.3.72" or "com.akylas.documentscanner/android/github/2.00.3/169"
        if "/" in tag:
            m_slash = re.search(r"/(\d+\.\d+(?:\.\d+)*)(?:/|$)", tag)
            if m_slash:
                return m_slash.group(1)
        m_prefixed = re.match(r"^[a-zA-Z_-]+[vV](\d[\d.]*(?:[-+._][a-zA-Z0-9]+)*)$", tag)
        if m_prefixed:
            return m_prefixed.group(1)
        return tag[1:] if tag[0] in "vV" else tag
    match = re.search(r"(?:^|[-_.])[vV](\d+(?:\.\d+)+)", stem)
    if match:
        return match.group(1).rstrip(".-")
    return updated_at.strip() or "Latest"


def human_size(size: int) -> str:
    if not size or size <= 0:
        return "Varies"
    if size >= 1024 * 1024:
        return f"{size / (1024 * 1024):.1f} MB"
    return f"{max(1, size // 1024)} KB"


def repo_url(kind: str, repo: str, package: str) -> str:
    if kind == "github":
        return f"https://github.com/{repo}"
    if kind == "gitlab":
        return f"https://gitlab.com/{repo}"
    if kind == "codeberg":
        return f"https://codeberg.org/{repo}"
    if package:
        return f"https://f-droid.org/packages/{package}"
    return ""


# ---------------------------------------------------------------------------
# Resolution
# ---------------------------------------------------------------------------

class Resolver:
    def __init__(self, fetcher: Fetcher):
        self.fetcher = fetcher
        self._memo: dict[tuple[str, str], tuple[str, list[dict]]] = {}
        self._lock = threading.Lock()

    def releases(self, kind: str, repo: str) -> tuple[str, list[dict]]:
        key = (kind, repo.lower())
        with self._lock:
            if key in self._memo:
                return self._memo[key]
        if kind == "github":
            data = self.fetcher.json(
                f"https://api.github.com/repos/{repo}/releases/latest",
                f"github-{repo}",
            )
            tag = data.get("tag_name") or "latest"
            assets = [
                {
                    "name": a.get("name", ""),
                    "size": int(a.get("size") or 0),
                    "url": a.get("browser_download_url", ""),
                    "date": (a.get("updated_at") or "")[:10],
                }
                for a in data.get("assets") or []
            ]
        elif kind == "gitlab":
            encoded = repo.replace("/", "%2F")
            data = self.fetcher.json(
                f"https://gitlab.com/api/v4/projects/{encoded}/releases?per_page=1",
                f"gitlab-{repo}",
            )
            release = (data or [{}])[0]
            tag = release.get("tag_name") or "latest"
            assets = []
            for link in (release.get("assets") or {}).get("links") or []:
                url = link.get("direct_asset_url") or link.get("url") or ""
                name = link.get("name") or url.rsplit("/", 1)[-1]
                assets.append({"name": name, "size": 0, "url": url, "date": (release.get("released_at") or "")[:10]})
        elif kind == "codeberg":
            data = self.fetcher.json(
                f"https://codeberg.org/api/v1/repos/{repo}/releases/latest",
                f"codeberg-{repo}",
            )
            tag = data.get("tag_name") or "latest"
            assets = [
                {
                    "name": a.get("name", ""),
                    "size": int(a.get("size") or 0),
                    "url": a.get("browser_download_url", ""),
                    "date": (a.get("created_at") or "")[:10],
                }
                for a in data.get("assets") or []
            ]
        else:
            raise ValueError(f"unsupported host {kind}")
        with self._lock:
            self._memo[key] = (tag, assets)
        return tag, assets

    def releases_matching(self, kind: str, repo: str, keyword: str, tag_prefix: str = "") -> tuple[str, list[dict]]:
        if not tag_prefix:
            tag, assets = self.releases(kind, repo)
            if pick_asset(assets, keyword) is not None or kind != "github":
                return tag, assets
        if kind != "github":
            return self.releases(kind, repo)
        key = ("github_list", repo.lower())
        with self._lock:
            cached = self._memo.get(key)
        if cached is not None:
            releases_list = cached[1]
        else:
            releases_list = self.fetcher.json(
                f"https://api.github.com/repos/{repo}/releases?per_page=20",
                f"github-list-{repo}",
            )
            with self._lock:
                self._memo[key] = ("list", releases_list if isinstance(releases_list, list) else [])
        for rel in releases_list if isinstance(releases_list, list) else []:
            if rel.get("draft") or rel.get("prerelease"):
                continue
            rtag = rel.get("tag_name") or ""
            if tag_prefix and not rtag.startswith(tag_prefix):
                continue
            rassets = [
                {
                    "name": a.get("name", ""),
                    "size": int(a.get("size") or 0),
                    "url": a.get("browser_download_url", ""),
                    "date": (a.get("updated_at") or "")[:10],
                }
                for a in rel.get("assets") or []
            ]
            if pick_asset(rassets, keyword) is not None:
                return rtag or "latest", rassets
        return self.releases(kind, repo)

    def nullforge(self) -> dict:
        return self.fetcher.json(nullforge.INDEX_URL, "nullforge-index")

    def fdroid(self, package: str) -> tuple[str, str]:
        data = self.fetcher.json(
            f"https://f-droid.org/api/v1/packages/{package}",
            f"fdroid-{package}",
        )
        version_code = str(data.get("suggestedVersionCode") or "")
        version_name = version_code
        for entry in data.get("packages") or []:
            if entry.get("versionName"):
                version_name = entry["versionName"]
                break
        url = f"https://f-droid.org/repo/{package}_{version_code}.apk"
        return version_name, url


# ---------------------------------------------------------------------------
# Build
# ---------------------------------------------------------------------------

def _resolve_one(source: dict, resolver: Resolver) -> tuple[dict | None, dict | None, tuple[str, str, list[dict]] | None, str | None]:
    spec = source.get("source") or {}
    kind = (spec.get("kind") or "github").lower()
    keyword = spec.get("asset_keyword") or ""
    repo = (spec.get("repo") or "").strip()
    package = (spec.get("package") or source.get("package") or "").strip()
    allow_pending = bool(spec.get("allow_pending", False))
    download_url = ""
    version = "Latest"
    size = "Varies"
    updated_at = ""
    rel_info: tuple[str, str, list[dict]] | None = None

    try:
        if kind == "nullforge":
            build = nullforge.build_for(resolver.nullforge(), spec.get("app", ""), spec.get("brand", ""))
            if build:
                kind, repo, keyword = "github", nullforge.REPO, build["keyword"]
                download_url, version, updated_at = build["url"], build["version"], build["date"]
                size = human_size(build["size"])
                package = build["package"] or package
        elif spec.get("direct_url"):
            download_url = spec["direct_url"]
            version = normalize_version("", download_url)
        elif kind == "fdroid":
            version, download_url = resolver.fdroid(package or spec.get("package", ""))
        else:
            tag_prefix = (spec.get("tag_prefix") or "").strip()
            best = None
            resolved_tag, resolved_assets = resolver.releases_matching(kind, repo, keyword, tag_prefix)
            best = pick_asset(resolved_assets, keyword)
            if repo:
                rel_info = (repo.lower(), resolved_tag, resolved_assets)
            if best is None:
                if allow_pending:
                    version = "Queued"
                elif not package:
                    return None, None, rel_info, f"{source['id']}: no .apk asset in {repo}"
                else:
                    version, download_url = resolver.fdroid(package)
                    kind = "fdroid"
            else:
                download_url = best["url"]
                updated_at = best.get("date") or ""
                size = human_size(best["size"])
                version = normalize_version(resolved_tag, best["name"], updated_at)
    except Exception as exc:  # noqa: BLE001
        if allow_pending:
            version = "Queued"
        else:
            return None, None, rel_info, f"{source['id']}: {exc}"

    # Never publish an entry that has nothing to download. allow_pending entries come back on their own once an upstream build appears.
    if not download_url:
        return None, None, rel_info, None
    if not download_url.lower().split("?")[0].endswith(".apk"):
        return None, None, rel_info, f"{source['id']}: resolved non-apk url {download_url}"

    entry_repo = repo if kind in ("github", "gitlab", "codeberg") else ""
    summary = (source.get("summary") or "").strip()
    screenshots = [s for s in (source.get("screenshots") or []) if isinstance(s, str) and s.startswith("https://")][:6]
    app_entry = {
        "id": source["id"],
        "name": source.get("name") or source["id"],
        "icon": source.get("icon") or "",
        "category": source.get("category") or "utility",
        "author": source.get("author") or "",
        "package": package,
        "repo": entry_repo,
        "version": version,
        "size": size,
        "platform": "Android",
        "downloadUrl": download_url,
        "releaseKeyword": keyword,
        "_kind": kind,
        "_added": source.get("added_at") or "",
        "_updated": updated_at,
        "_summary": summary,
        "_screenshots": screenshots,
    }
    detail_entry = {
        "description": summary,
        "screenshots": screenshots,
        "officialSite": repo_url(kind, repo, package),
    }
    return app_entry, detail_entry, rel_info, None


def build(sources: dict, fetcher: Fetcher, resolver: Resolver) -> tuple[list[dict], dict, list[str]]:
    apps: list[dict] = []
    details: dict[str, dict] = {}
    failures: list[str] = []
    repo_releases: dict[str, tuple[str, list[dict]]] = {}

    source_list = sources.get("apps", [])
    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(lambda s: _resolve_one(s, resolver), source_list))

    for source, (app_entry, detail_entry, rel_info, err) in zip(source_list, results):
        if rel_info:
            rkey, tag, assets = rel_info
            repo_releases[rkey] = (tag, assets)
        if err:
            failures.append(err)
            continue
        if app_entry and detail_entry:
            apps.append(app_entry)
            details[source["id"]] = detail_entry

    return apps, {"details": details, "releases": repo_releases}, failures


def to_legacy(app: dict) -> dict:
    kind = app["_kind"]
    repo = app["repo"]
    return {
        "id": app["id"],
        "name": app["name"],
        "description": app.get("_summary") or "",
        "icon": app["icon"],
        "version": app["version"],
        "latestVersion": app["version"],
        "downloadUrl": app["downloadUrl"],
        "repoUrl": repo_url(kind, repo, app["package"]),
        "githubRepo": repo if kind == "github" and repo else None,
        "gitlabRepo": repo if kind == "gitlab" and repo else None,
        "gitlabDomain": None,
        "codebergRepo": repo if kind == "codeberg" and repo else None,
        "releaseKeyword": app["releaseKeyword"] or None,
        "packageName": app["package"],
        "category": app["category"],
        "platform": "Android",
        "size": app["size"],
        "author": app["author"],
        "screenshots": app.get("_screenshots") or [],
        "officialSite": repo_url(kind, repo, app["package"]),
        "addedAt": app.get("_added") or "",
        "updatedAt": app.get("_updated") or "",
    }


def write_plane(out: Path, apps: list[dict], extras: dict, sources: dict, failures: list[str]) -> dict:
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    legacy = [to_legacy(a) for a in apps]
    (out / "apps.json").write_text(json.dumps(legacy, ensure_ascii=False, separators=(",", ":")))

    catalog_groups: dict[str, list[dict]] = {}
    version_groups: dict[str, list[tuple[str, str]]] = {}
    for app in apps:
        catalog_groups.setdefault(part_of(app["id"], 1), []).append(app)
        version_groups.setdefault(part_of(app["id"], 1), []).append((app["id"], app["version"]))

    (out / "catalog").mkdir(exist_ok=True)
    for part, group in catalog_groups.items():
        (out / "catalog" / f"{part}.hs1").write_bytes(encode_catalog(group))

    (out / "versions").mkdir(exist_ok=True)
    for part, group in version_groups.items():
        (out / "versions" / f"{part}.json").write_bytes(encode_versions(group))

    detail_groups: dict[tuple[str, str], dict] = {}
    for app in apps:
        detail = extras["details"].get(app["id"])
        if detail:
            detail_groups.setdefault(shard_of(app["id"]), {})[app["id"]] = detail
    for (a, b), payload in detail_groups.items():
        target = out / "detail" / a
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{b}.json").write_text(json.dumps(payload, ensure_ascii=False))

    release_groups: dict[tuple[str, str], dict] = {}
    for repo, (tag, assets) in extras["releases"].items():
        bucket = {
            repo: {
                "p": "",
                "r": [
                    {
                        "t": tag,
                        "n": "",
                        "p": 0,
                        "d": 0,
                        "b": "",
                        "a": [
                            {"n": asset["name"], "s": asset["size"], "u": asset["url"], "c": 0}
                            for asset in assets
                            if (asset.get("name") or "").lower().endswith(".apk")
                        ],
                    }
                ],
            }
        }
        release_groups.setdefault(shard_of(repo), {}).update(bucket)
    for (a, b), payload in release_groups.items():
        target = out / "releases" / a
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{b}.json").write_text(json.dumps(payload, ensure_ascii=False))

    categories: dict[str, int] = {}
    for app in apps:
        categories[app["category"]] = categories.get(app["category"], 0) + 1

    generated_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    index = {
        "schema": SCHEMA,
        "format": FORMAT,
        "generated_at": generated_at,
        "apps": len(apps),
        "repos": len(extras["releases"]),
        "part_bytes": 1,
        "parts": 256,
        "categories": categories,
    }
    (out / "index.json").write_text(json.dumps(index, indent=1))

    patches = {}
    for track in sources.get("patch_tracking") or []:
        kind = (track.get("kind") or "github").lower()
        repo = track.get("repo") or ""
        try:
            data_fetcher = extras.get("_fetcher")
            tag = ""
            if kind == "github" and data_fetcher:
                release = data_fetcher.json(
                    f"https://api.github.com/repos/{repo}/releases/latest",
                    f"github-{repo}",
                )
                tag = release.get("tag_name") or ""
            patches[track.get("name") or repo] = {"repo": repo, "tag": tag}
        except Exception as exc:  # noqa: BLE001
            patches[track.get("name") or repo] = {"repo": repo, "tag": "", "error": str(exc)}

    manifest = {
        "catalog": sources.get("catalog", {}),
        "generated_at": generated_at,
        "apps": len(apps),
        "schema": SCHEMA,
        "mirrors": ["cdn.jsdelivr.net", "raw.githubusercontent.com"],
        "patches": patches,
        "failures": failures,
    }
    (out / "catalog-manifest.json").write_text(json.dumps(manifest, indent=2))
    return index


# ---------------------------------------------------------------------------
# Self-test / CLI
# ---------------------------------------------------------------------------

def merge_approved(sources: dict, approved: list[dict]) -> int:
    """Add apps accepted on the owner dashboard. An entry already in sources.json wins."""
    apps = sources.setdefault("apps", [])

    def keys(app: dict) -> set[str]:
        source = app.get("source") or {}
        where = (source.get("repo") or source.get("package") or "").lower()
        return {app.get("id", ""), f"{source.get('kind', 'github')}:{where}"}

    taken = set().union(*(keys(app) for app in apps)) if apps else set()
    added = 0
    for app in approved:
        if keys(app) & taken:
            continue
        apps.append(app)
        taken |= keys(app)
        added += 1
    return added


def fetch_approved(api_url: str) -> list[dict]:
    # A failure stops the build, so accepted apps never drop out of the published catalog.
    request = urllib.request.Request(api_url.rstrip("/") + "/catalog/approved", headers={"User-Agent": "handset-catalog-bot"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())["apps"]


def self_test() -> int:
    merged = {"apps": [{"id": "a", "source": {"kind": "github", "repo": "Own/A"}}]}
    extra = [
        {"id": "a2", "source": {"kind": "github", "repo": "own/a"}},
        {"id": "b", "source": {"kind": "github", "repo": "own/b"}},
    ]
    assert merge_approved(merged, extra) == 1 and [app["id"] for app in merged["apps"]] == ["a", "b"]
    sample = [
        {
            "id": "newpipe", "name": "NewPipe", "icon": "https://example.org/i.png",
            "category": "media", "author": "Team", "package": "org.schabi.newpipe",
            "repo": "TeamNewPipe/NewPipe", "version": "0.27.0", "size": "9.9 MB",
            "platform": "Android", "downloadUrl": "https://example.org/NewPipe.apk",
            "releaseKeyword": "",
        },
        {
            "id": "youtube-revanced", "name": "YouTube Morphe", "icon": "",
            "category": "media", "author": "", "package": "app.morphe.android.youtube",
            "repo": "sunrakudev7/handset-builds", "version": "21.23.492", "size": "Varies",
            "platform": "Android", "downloadUrl": "https://example.org/youtube.apk",
            "releaseKeyword": "youtube-universal",
        },
    ]
    decoded = decode_catalog(encode_catalog(sample))
    assert len(decoded) == len(sample), decoded
    aliases = {"packageName": "package"}
    for original, roundtrip in zip(sample, decoded):
        for key in COLUMNS:
            expected = original[aliases.get(key, key)]
            actual = roundtrip[key]
            assert expected == actual, f"{key}: {expected!r} != {actual!r}"
    assert part_of("youtube-revanced", 1) == part_of("youtube-revanced", 1)
    assert len(part_of("x", 1)) == 2 and len(shard_of("x")) == 2
    assert normalize_version("morphe-apps-v2026.12.19", "youtube-morphe-v21.23.492-arm64-v8a-2026.12.15.apk") == "21.23.492"
    assert normalize_version("photos-v1.3.72", "ente-photos-v1.3.72.apk") == "1.3.72"
    assert normalize_version("com.akylas.documentscanner/android/github/2.00.3/169", "app-arm64-v8a-release.apk") == "2.00.3"
    assert normalize_version("all", "discord-reseam.apk", "2026-12-25") == "2026-12-25"
    assert normalize_version("all", "instagram-arm64-v8a-reseam.apk", "2026-12-25") == "2026-12-25"
    assert normalize_version("260820", "tiktok-kveld9-v48.3.3-arm64-v8a.apk") == "48.3.3"
    picked_music = pick_asset(
        [
            {"name": "amazon_music-morphe-v26.36.1-universal-2026.12.15.apk", "size": 1, "url": "u1"},
            {"name": "music-morphe-v9.35.54-arm64-v8a-2026.12.15.apk", "size": 1, "url": "u2"},
        ],
        "music-morphe",
    )
    assert picked_music and picked_music["name"].startswith("music-morphe"), picked_music
    tiktok_lite_assets = [
        {"name": "tiktok_lite-morphe-v47.8.2-arm64-v8a-2026.12.15.apk", "size": 1, "url": "u1"},
    ]
    assert pick_asset(tiktok_lite_assets, "tiktok-") is None
    assert pick_asset(tiktok_lite_assets, "tiktok_lite-") is not None
    versions = [
        {"name": "youtube-universal-morphe-v21.30.216.apk", "size": 1, "url": "old"},
        {"name": "youtube-universal-morphe-v21.35.448.apk", "size": 1, "url": "new"},
        {"name": "youtube-x86-morphe-v22.0.1.apk", "size": 1, "url": "x86"},
    ]
    assert pick_asset(versions, "youtube-")["url"] == "new"
    assert pick_asset(list(reversed(versions)), "youtube-")["url"] == "new"
    nullforge_self_test()
    print("self-test ok")
    return 0


def nullforge_self_test() -> None:
    def build(tag: str, release: str, patches: int, source_ref: int = 0) -> dict:
        return {"releaseType": release, "publishedAt": tag, "patchSourceRef": source_ref, "patchSetRef": patches,
                "assets": [{"name": f"app-x-v{tag}-all.apk", "arch": "all", "browser_download_url": tag}]}

    def app(key: str, brand: str, builds: list) -> dict:
        return {"appKey": key, "appName": key, "brands": [{"brandKey": brand, "builds": builds}]}

    index = {
        "patchSourceSets": [["someone/patches.mpp"], ["someone/app-release.apk"]],
        "patchSets": [["Hide ads", "Remove premium upsell"], ["Unlock premium"], []],
        "apps": [
            app("clean", "x", [build("1", "stable", 0), build("2", "beta", 0)]),
            app("unlock", "x", [build("1", "stable", 1)]),
            app("betaonly", "x", [build("2", "beta", 0)]),
            app("nonmpp", "x", [build("1", "stable", 2, source_ref=1)]),
            app("official", nullforge.OFFICIAL, [build("1", "stable", 1)]),
            app("netflix", "x", [build("1", "stable", 0)]),
        ],
    }
    assert nullforge.blocks(["Hide ads", "Block ad telemetry", "In-house ad only", "Add button"]) == {
        "ads": ["Hide ads"], "trackers": ["Block ad telemetry"],
    }
    picked = {key: found["url"] for key, _, _, found in nullforge.pick(index)}
    assert picked == {"clean": "1", "unlock": "1", "betaonly": "2", "official": "1"}, picked


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default=str(ROOT / "dist"))
    parser.add_argument("--sources", default=str(PIPELINE / "sources.json"))
    parser.add_argument("--token", default=os.environ.get("GITHUB_TOKEN", ""))
    parser.add_argument("--only", default="", help="comma separated app ids")
    parser.add_argument("--cache-dir", default=str(PIPELINE / ".cache"))
    parser.add_argument("--cache-ttl", type=int, default=6 * 3600)
    parser.add_argument("--min-apps", type=int, default=3)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        return self_test()

    sources_path = Path(args.sources)
    if not sources_path.exists():
        print(f"missing {sources_path}; run bootstrap_sources.py first", file=sys.stderr)
        return 2
    sources = json.loads(sources_path.read_text())
    api_url = os.environ.get("HANDSET_API_URL", "")
    if api_url:
        print(f"added {merge_approved(sources, fetch_approved(api_url))} apps from the dashboard")

    if args.only:
        keep = {item.strip() for item in args.only.split(",") if item.strip()}
        sources["apps"] = [a for a in sources["apps"] if a["id"] in keep]

    fetcher = Fetcher(args.token or None, Path(args.cache_dir), args.cache_ttl)
    resolver = Resolver(fetcher)
    apps, extras, failures = build(sources, fetcher, resolver)
    extras["_fetcher"] = fetcher

    if len(apps) < args.min_apps:
        print(f"only {len(apps)} apps resolved (min {args.min_apps}); refusing to publish", file=sys.stderr)
        for failure in failures:
            print("  " + failure, file=sys.stderr)
        return 3

    index = write_plane(Path(args.out), apps, extras, sources, failures + fetcher.warnings)
    api = os.environ.get("HANDSET_API_URL", "").rstrip("/")
    if api:
        try:
            votes = fetcher.json(f"{api}/votes", "votes")
            (Path(args.out) / "votes.json").write_text(json.dumps(votes, separators=(",", ":")))
        except Exception as exc:  # noqa: BLE001 - the catalog is still usable without votes
            print(f"votes skipped: {exc}", file=sys.stderr)
    print(f"wrote {index['apps']} apps / {index['repos']} repos to {args.out}")
    if failures:
        print(f"{len(failures)} app(s) failed:", file=sys.stderr)
        for failure in failures:
            print("  " + failure, file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
