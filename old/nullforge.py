#!/usr/bin/env python3
"""Picks Morphe builds from NullForge's build index.

Run as a script to write assets/blocks.json, the ads and trackers each listed build removes.

A build is taken when its patches are Morphe patches, preferring stable non-variant builds
and falling back to beta or Android TV variants when needed. NullForge releases only hold
what changed that run, so the index is the one place that lists the latest build of every app.
"""
import hashlib
import json
import re
import sys
import urllib.request
from pathlib import Path

REPO = "nullcpy/rvb"
INDEX_URL = "https://raw.githubusercontent.com/nullcpy/nullcpy.github.io/main/data.json"
OFFICIAL = "morphe"
# Paid streaming services, which the store does not list.
STREAMING = {"crunchyroll", "disney", "hbomax", "netflix", "peacock", "primevideo", "twitch"}
# Patch sources the store does not use, kept as SHA-256 of the lowercase owner.
SKIP_OWNERS = {"ee975724ef155ce37e2161af2628bf94aaeeff5cb0cd712e9e2586b641b837cb"}
# Read from patch names: a verb that takes something away, then what it takes.
ADS = re.compile(r"\b(hide|remove|block|disable|skip|mute|strip)\b.*\bads?\b|\bad[- ]?free\b|sponsorblock", re.I)
AD_DATA = re.compile(r"\bads? (telemetry|tracking|analytics)\b", re.I)
TRACKERS = re.compile(r"\b(remove|block|disable|strip)\b.*(track|telemetry|analytics|\bad_id\b)|telemetry elimination", re.I)
ARCHES = ("all", "universal", "arm64", "arm64-v8a")


def build_for(index, app_key, brand):
    """The newest matching build of one app from one patch author, or None if there is none to take."""
    app = next((a for a in index["apps"] if a["appKey"] == app_key), None)
    found = next((b for b in (app or {}).get("brands", []) if b["brandKey"] == brand), None)
    if not found or app_key in STREAMING:
        return None
    candidates = [
        b for b in found["builds"]
        if b.get("releaseType") in ("stable", "beta")
        and (not b.get("variant") or b.get("variant") == "Android TV")
        and not b.get("subVariant")
    ]
    candidates.sort(
        key=lambda b: (b.get("releaseType") == "stable", not b.get("variant"), b.get("publishedAt", "")),
        reverse=True,
    )
    for build in candidates:
        apks = {a.get("arch"): a for a in build["assets"]
                if a["name"].endswith(".apk") and "-module-" not in a["name"]}
        asset = next((apks[arch] for arch in ARCHES if arch in apks), None)
        if not asset:
            continue
        sources = index["patchSourceSets"][int(build["patchSourceRef"])]
        owners = {hashlib.sha256(s.split("/")[0].lower().encode()).hexdigest() for s in sources}
        ref = asset.get("patchSetRef", build.get("patchSetRef"))
        patches = index["patchSets"][int(ref)] if ref is not None else []
        if not sources or not all(s.endswith(".mpp") for s in sources) or owners & SKIP_OWNERS:
            continue
        if brand != OFFICIAL and not patches:
            continue
        keyword = re.match(r"(.*?-v)\d", asset["name"])
        variant = build.get("variant")
        package = next(
            (v.get("packageName") for v in found.get("variants", [])
             if v.get("variant") == variant and not v.get("subVariant")),
            "",
        ) or next(
            (v.get("packageName") for v in found.get("variants", [])
             if not v.get("variant") and not v.get("subVariant")),
            "",
        )
        return {
            "url": asset["browser_download_url"],
            "name": asset["name"],
            "size": int(asset.get("size") or 0),
            "version": asset.get("version") or build.get("version") or "",
            "date": build["publishedAt"][:10],
            "keyword": keyword.group(1) if keyword else "",
            "package": package or "",
            "patches": patches,
        }
    return None


def pick(index):
    """One (app key, app name, patch author, build) per app: official first, then most downloaded."""
    for app in index["apps"]:
        brands = sorted(
            app["brands"],
            key=lambda b: (b["brandKey"] != OFFICIAL, -int(b.get("totalDownloads") or 0)),
        )
        for brand in brands:
            build = build_for(index, app["appKey"], brand["brandKey"])
            if build:
                yield app["appKey"], app["appName"], brand["brandKey"], build
                break


def blocks(patches):
    """The patches of one build that remove ads or trackers, by name."""
    names = sorted({p.strip() for p in patches})
    found = {
        "ads": [p for p in names if ADS.search(p) and not AD_DATA.search(p)],
        "trackers": [p for p in names if TRACKERS.search(p)],
    }
    return {kind: hits for kind, hits in found.items() if hits}


def main():
    root = Path(__file__).resolve().parent
    if len(sys.argv) > 1:
        index = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    else:
        with urllib.request.urlopen(INDEX_URL, timeout=60) as reply:
            index = json.load(reply)
    # Matched by download link, so each list describes the very file the store ships.
    patches = {}
    for app in index["apps"]:
        for brand in app["brands"]:
            for build in brand["builds"]:
                for asset in build["assets"]:
                    ref = asset.get("patchSetRef", build.get("patchSetRef"))
                    if ref is not None:
                        patches[asset["browser_download_url"]] = index["patchSets"][int(ref)]
    assets = root.parent / "app/src/main/assets"
    listed = {}
    for app in json.loads((assets / "catalog.json").read_text(encoding="utf-8")):
        found = blocks(patches.get(app.get("downloadUrl"), []))
        if found:
            listed[app["id"]] = found
    out = assets / "blocks.json"
    out.write_text(json.dumps(listed, ensure_ascii=False, separators=(",", ":")) + "\n", encoding="utf-8")
    print(f"{len(listed)} builds remove ads or trackers")


if __name__ == "__main__":
    main()
