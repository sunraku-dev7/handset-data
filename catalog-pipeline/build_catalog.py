#!/usr/bin/env python3
"""Build an owned Handset catalog data plane from upstream release sources.

Reads `catalog-pipeline/sources.json` (see bootstrap_sources.py), asks each upstream
host for its latest release, and writes a complete Schema-3 data plane:

    apps.json                 fast-path catalog (one flat JSON list)
    index.json                shard metadata
    catalog/<pp>.bin          schema-3 catalog shards
    versions/<pp>.bin         id -> latest version shards
    releases/<aa>/<bb>.json   per-repo release buckets (fallback resolution)
    detail/<aa>/<bb>.json     descriptions / screenshots / sites
    catalog-manifest.json     generation metadata (patches, counts, failures)

The output matches app/.../data/catalog/CatalogDataPlane.kt so the app reads
directly from the published data branch.

Usage:
    GITHUB_TOKEN=... python3 catalog-pipeline/build_catalog.py --out dist
    python3 catalog-pipeline/build_catalog.py --self-test
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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

ROOT = Path(__file__).resolve().parent.parent
PIPELINE = Path(__file__).resolve().parent

MAGIC = b"ORD3"
SCHEMA = 3
COLUMNS = [
    "id", "name", "icon", "category", "author",
    "packageName", "repo", "version", "size", "platform",
    "downloadUrl", "releaseKeyword",
]
PLATFORMS = ["Android", "Windows", "Linux", "iOS", "Web"]
REPO = os.environ.get("HANDSET_REPO", "sunraku-dev7/handset-store")
MORPHE_PRIMARY_REPO = "X-Abhishek-X/Morphe-Automated-Build-Scripts"
SECONDARY_MORPHE_MIRRORS = [
    "krvstek/uni-apks",
    "nullcpy/rvb",
    "byehi98/revanced-builder",
    "monsivamon/morpheapp-apk",
]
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
# Hashing / encoding
# ---------------------------------------------------------------------------

def fnv1a64(text: str) -> int:
    h = 0xCBF29CE484222325
    for byte in text.encode("utf-8"):
        h ^= byte
        h = (h * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return h


def part_of(key: str, part_bytes: int = 1) -> str:
    h = fnv1a64(key)
    out = []
    for _ in range(part_bytes):
        out.append(f"{h & 0xFF:02x}")
        h >>= 8
    return "".join(out)


def shard_of(key: str) -> tuple[str, str]:
    h = fnv1a64(key)
    return f"{h & 0xFF:02x}", f"{(h >> 8) & 0xFF:02x}"


def varint(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def enc_str(text: str) -> bytes:
    raw = text.encode("utf-8")
    return varint(len(raw)) + raw


def build_table(values: list[str]) -> tuple[bytes, dict[str, int]]:
    index: dict[str, int] = {}
    unique: list[str] = []
    for value in values:
        if value not in index:
            index[value] = len(unique)
            unique.append(value)
    out = bytearray(varint(len(unique)))
    for value in unique:
        out += enc_str(value)
    return bytes(out), index


def split_icon(url: str) -> tuple[str, str]:
    if "://" not in url:
        return "", url
    scheme, rest = url.split("://", 1)
    if "/" in rest:
        host, tail = rest.split("/", 1)
        return f"{scheme}://{host}", "/" + tail
    return f"{scheme}://{rest}", ""


def encode_catalog(apps: list[dict]) -> bytes:
    hosts: list[str] = []
    host_index: dict[str, int] = {}
    tails: list[str] = []
    host_per_row: list[int] = []
    for app in apps:
        host, tail = split_icon(app["icon"])
        if host not in host_index:
            host_index[host] = len(hosts)
            hosts.append(host)
        host_per_row.append(host_index[host])
        tails.append(tail)

    columns = {
        0: [a["id"] for a in apps],
        1: [a["name"] for a in apps],
        2: tails,
        3: [a["category"] for a in apps],
        4: [a["author"] for a in apps],
        5: [a["package"] for a in apps],
        6: [a["repo"] for a in apps],
        7: [a["version"] for a in apps],
        8: [a["size"] for a in apps],
        9: [a["platform"] for a in apps],
        10: [a["downloadUrl"] for a in apps],
        11: [a["releaseKeyword"] for a in apps],
    }
    tables: list[bytes] = []
    indexes: list[dict[str, int]] = []
    for i in range(len(COLUMNS)):
        table, index = build_table(columns[i])
        tables.append(table)
        indexes.append(index)

    out = bytearray(MAGIC)
    out.append(SCHEMA)
    out += varint(len(apps))
    for table in tables:
        out += table
    out += build_table(hosts)[0]

    for row, app in enumerate(apps):
        out += varint(indexes[0][app["id"]])
        out += varint(indexes[1][app["name"]])
        out += varint(host_per_row[row])
        out += enc_str(tails[row])
        out += varint(indexes[3][app["category"]])
        out += varint(indexes[4][app["author"]])
        out += varint(indexes[5][app["package"]])
        out += varint(indexes[6][app["repo"]])
        out += varint(indexes[7][app["version"]])
        out += varint(indexes[8][app["size"]])
        out += varint(PLATFORMS.index(app["platform"]))
        out += varint(indexes[10][app["downloadUrl"]])
        out += varint(indexes[11][app["releaseKeyword"]])
    return bytes(out)


def encode_versions(pairs: list[tuple[str, str]]) -> bytes:
    ids = [p[0] for p in pairs]
    versions = [p[1] for p in pairs]
    ids_table, id_index = build_table(ids)
    ver_table, ver_index = build_table(versions)
    out = bytearray(MAGIC)
    out.append(SCHEMA)
    out += varint(len(pairs))
    out += ids_table
    out += ver_table
    for app_id, version in pairs:
        out += varint(id_index[app_id])
        out += varint(ver_index[version])
    return bytes(out)


# ---------------------------------------------------------------------------
# Decoder used by --self-test (mirrors CatalogDataPlane.kt)
# ---------------------------------------------------------------------------

class _Reader:
    def __init__(self, blob: bytes):
        self.blob = blob
        self.pos = 4

    def u8(self) -> int:
        value = self.blob[self.pos]
        self.pos += 1
        return value

    def varint(self) -> int:
        shift = 0
        result = 0
        while True:
            byte = self.u8()
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    def string(self) -> str:
        size = self.varint()
        text = self.blob[self.pos:self.pos + size].decode("utf-8")
        self.pos += size
        return text

    def table(self) -> list[str]:
        return [self.string() for _ in range(self.varint())]


def decode_catalog(blob: bytes) -> list[dict]:
    assert blob[:4] == MAGIC, "bad magic"
    reader = _Reader(blob)
    assert reader.u8() == SCHEMA
    count = reader.varint()
    tables = [reader.table() for _ in COLUMNS]
    hosts = reader.table()
    out = []
    for _ in range(count):
        values = []
        for i in range(len(COLUMNS)):
            idx = reader.varint()
            if i == 2:
                tail = reader.string()
                host = hosts[idx] if idx < len(hosts) else ""
                values.append(host + tail)
            elif i == 9:
                values.append(PLATFORMS[idx] if idx < len(PLATFORMS) else "Unknown")
            else:
                values.append(tables[i][idx] if idx < len(tables[i]) else "")
        out.append(dict(zip(COLUMNS, values)))
    return out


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
    if low.startswith(kw):
        return True
    stem = kw.rstrip("-_")
    norm_kw = re.sub(r"[^a-z0-9]", "", stem)
    if len(norm_kw) >= 4:
        return kw in low or norm_kw in re.sub(r"[^a-z0-9]", "", low)
    if stem:
        return bool(re.search(rf"(?:^|[-_.]){re.escape(stem)}(?:[-_.]|$)", low))
    return kw in low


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
        return base

    return max(candidates, key=score)


def normalize_version(tag: str, asset_name: str) -> str:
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
    if tag and tag.lower() != "latest":
        # Monorepo tag like "photos-v1.3.72" or "com.akylas.documentscanner/android/github/2.00.3/169"
        if "/" in tag:
            m_slash = re.search(r"/(\d+\.\d+(?:\.\d+)*)(?:/|$)", tag)
            if m_slash:
                return m_slash.group(1)
        m_prefixed = re.match(r"^[a-zA-Z_-]+[vV](\d[\d.]*(?:[-+._][a-zA-Z0-9]+)*)$", tag)
        if m_prefixed:
            return m_prefixed.group(1)
        return tag[1:] if tag[0] in "vV" else tag
    match = re.search(r"[vV](\d[\d.]*)", stem)
    return match.group(1).rstrip(".-") if match else "Latest"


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
                assets.append({"name": name, "size": 0, "url": url})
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
                }
                for a in rel.get("assets") or []
            ]
            if pick_asset(rassets, keyword) is not None:
                return rtag or "latest", rassets
        return self.releases(kind, repo)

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
    rel_info: tuple[str, str, list[dict]] | None = None

    try:
        if spec.get("direct_url"):
            download_url = spec["direct_url"]
            version = normalize_version("", download_url)
        elif kind == "fdroid":
            version, download_url = resolver.fdroid(package or spec.get("package", ""))
        else:
            tag_prefix = (spec.get("tag_prefix") or "").strip()
            best = None
            resolved_repo = repo
            resolved_tag = "latest"
            resolved_assets: list[dict] = []
            try:
                tag, assets = resolver.releases_matching(kind, repo, keyword, tag_prefix)
                resolved_tag, resolved_assets = tag, assets
                best = pick_asset(assets, keyword)
            except Exception:
                if kind != "github" or repo.lower() != MORPHE_PRIMARY_REPO.lower():
                    raise

            # Fallback to verified secondary Morphe mirrors if primary missed or failed
            if best is None and kind == "github" and repo.lower() == MORPHE_PRIMARY_REPO.lower() and keyword:
                for mirror_repo in SECONDARY_MORPHE_MIRRORS:
                    try:
                        m_tag, m_assets = resolver.releases_matching("github", mirror_repo, keyword, "")
                        m_best = pick_asset(m_assets, keyword)
                        if m_best is not None:
                            resolved_repo = mirror_repo
                            resolved_tag = m_tag
                            resolved_assets = m_assets
                            best = m_best
                            break
                    except Exception:
                        continue

            if resolved_repo:
                rel_info = (resolved_repo.lower(), resolved_tag, resolved_assets)
            if best is None:
                if allow_pending:
                    version = "Queued"
                elif not package:
                    return None, None, rel_info, f"{source['id']}: no .apk asset in {repo}"
                else:
                    version, download_url = resolver.fdroid(package)
                    kind = "fdroid"
            else:
                repo = resolved_repo
                download_url = best["url"]
                size = human_size(best["size"])
                version = normalize_version(resolved_tag, best["name"])
    except Exception as exc:  # noqa: BLE001
        if allow_pending:
            version = "Queued"
        else:
            return None, None, rel_info, f"{source['id']}: {exc}"

    if not allow_pending and not download_url.lower().split("?")[0].endswith(".apk"):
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
        (out / "catalog" / f"{part}.bin").write_bytes(encode_catalog(group))

    (out / "versions").mkdir(exist_ok=True)
    for part, group in version_groups.items():
        (out / "versions" / f"{part}.bin").write_bytes(encode_versions(group))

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

def self_test() -> int:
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
    picked_music = pick_asset(
        [
            {"name": "amazon_music-morphe-v26.36.1-universal-2026.12.15.apk", "size": 1, "url": "u1"},
            {"name": "music-morphe-v9.35.54-arm64-v8a-2026.12.15.apk", "size": 1, "url": "u2"},
        ],
        "music-morphe",
    )
    assert picked_music and picked_music["name"].startswith("music-morphe"), picked_music
    print("self-test ok")
    return 0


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
    print(f"wrote {index['apps']} apps / {index['repos']} repos to {args.out}")
    if failures:
        print(f"{len(failures)} app(s) failed:", file=sys.stderr)
        for failure in failures:
            print("  " + failure, file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
