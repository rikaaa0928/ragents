#!/usr/bin/env python3
import argparse
import hashlib
import json
import os
import shutil
import tomllib
from datetime import datetime, timezone
from pathlib import Path


def parse_semver(v: str) -> tuple[int, int, int]:
    parts = v.strip().split(".")
    if len(parts) != 3:
        raise ValueError(f"invalid semver '{v}'")
    return (int(parts[0]), int(parts[1]), int(parts[2]))


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(65536):
            h.update(chunk)
    return h.hexdigest()


def load_release_asset_urls(path: Path) -> dict[str, str]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items() if isinstance(v, str) and v.strip()}
    if isinstance(raw, list):
        mapping: dict[str, str] = {}
        for item in raw:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "").strip()
            url = str(item.get("browser_download_url") or "").strip()
            if name and url:
                mapping[name] = url
        return mapping
    raise ValueError(f"unsupported release assets JSON format in '{path}'")


def prune_unreferenced_blobs(out_dir: Path, base_url: str, extra_keep: set[str] | None = None) -> int:
    blobs_dir = out_dir / "blobs"
    packages_dir = out_dir / "packages"
    if not blobs_dir.is_dir():
        return 0

    referenced: set[str] = set(extra_keep or ())
    abs_prefix = f"{base_url}/blobs/" if base_url else ""
    if packages_dir.is_dir():
        for pkg_file in packages_dir.glob("*.json"):
            pkg = json.loads(pkg_file.read_text(encoding="utf-8"))
            for ver_meta in pkg.get("versions", {}).values():
                urls = [ver_meta.get("wasm_url"), *(ver_meta.get("mirrors") or [])]
                for raw_url in urls:
                    url = str(raw_url or "").strip()
                    rel_name = ""
                    if url.startswith("blobs/"):
                        rel_name = url.removeprefix("blobs/")
                    elif abs_prefix and url.startswith(abs_prefix):
                        rel_name = url.removeprefix(abs_prefix)
                    if rel_name and "/" not in rel_name and "\\" not in rel_name:
                        referenced.add(rel_name)
                        referenced.add(f"{rel_name}.sha256")

    removed = 0
    for item in sorted(blobs_dir.iterdir()):
        if item.is_file() and item.name not in referenced:
            item.unlink()
            removed += 1

    if not any(blobs_dir.iterdir()):
        blobs_dir.rmdir()
    return removed


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build/update static 4-layer ragents extension registry directory"
    )
    parser.add_argument("--extensions-root", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, default=None)
    parser.add_argument(
        "--base-url",
        type=str,
        default="",
        help="Public registry base URL (e.g. https://rikaaa0928.github.io/ragents). Omit for relative URLs.",
    )
    parser.add_argument(
        "--relative-urls",
        action="store_true",
        help="Emit relative 'blobs/<name>-<version>.wasm' URLs in packages/*.json regardless of --base-url",
    )
    parser.add_argument(
        "--wasm-base-url",
        type=str,
        default="",
        help="External base URL hosting .wasm assets (e.g. GitHub Release download base URL); skips copying blobs to out-dir",
    )
    parser.add_argument(
        "--github-release-assets",
        type=Path,
        default=None,
        help="Optional JSON file from softprops/action-gh-release outputs.assets to resolve exact browser_download_url",
    )
    parser.add_argument(
        "--artifacts-dir",
        type=Path,
        default=None,
        help="Optional directory to stage <name>-<version>.wasm and .sha256 files for external upload",
    )
    parser.add_argument(
        "--stage-only",
        action="store_true",
        help="Only stage .wasm and .sha256 files into --artifacts-dir without generating registry metadata",
    )
    parser.add_argument(
        "--copy-blobs",
        action="store_true",
        help="Force copying .wasm/.sha256 into <out-dir>/blobs even when --wasm-base-url or --github-release-assets is set",
    )
    parser.add_argument(
        "--prune-unreferenced-blobs",
        action="store_true",
        help="Remove files in <out-dir>/blobs not referenced by any package version in <out-dir>/packages/*.json",
    )
    parser.add_argument("--only", type=str, default="", help="Optional single extension dir name")
    parser.add_argument(
        "--version-override",
        type=str,
        default="",
        help="Optional SemVer override (e.g. from tag ext/shell-v0.2.0)",
    )
    args = parser.parse_args()

    wasm_base_url = args.wasm_base_url.strip().rstrip("/")
    if args.relative_urls and (wasm_base_url or args.github_release_assets is not None):
        parser.error("--relative-urls cannot be combined with --wasm-base-url or --github-release-assets")
    if args.stage_only and args.artifacts_dir is None:
        parser.error("--stage-only requires --artifacts-dir")
    if not args.stage_only and args.out_dir is None:
        parser.error("--out-dir is required unless --stage-only is set")

    release_assets: dict[str, str] = {}
    if args.github_release_assets is not None:
        release_assets = load_release_asset_urls(args.github_release_assets)

    repo_toml_path = args.extensions_root / "ragents-repo.toml"
    with repo_toml_path.open("rb") as f:
        repo_cfg = tomllib.load(f)

    repo_meta = repo_cfg["repo"]
    base_url = args.base_url.strip().rstrip("/")
    external_wasm_mode = bool(wasm_base_url or args.github_release_assets is not None)
    should_copy_blobs = (not args.stage_only) and (args.copy_blobs or not external_wasm_mode)

    if args.artifacts_dir is not None:
        args.artifacts_dir.mkdir(parents=True, exist_ok=True)

    extensions_index: dict[str, dict] = {}
    copied_blobs: set[str] = set()
    packages_dir: Path | None = None
    blobs_dir: Path | None = None
    index_path: Path | None = None
    if not args.stage_only:
        out_dir = args.out_dir
        assert out_dir is not None
        packages_dir = out_dir / "packages"
        blobs_dir = out_dir / "blobs"
        packages_dir.mkdir(parents=True, exist_ok=True)
        if should_copy_blobs:
            blobs_dir.mkdir(parents=True, exist_ok=True)
        index_path = out_dir / "index.json"
        if index_path.is_file():
            existing_index = json.loads(index_path.read_text(encoding="utf-8"))
            extensions_index = existing_index.get("extensions", {})

    matched = 0
    for ext_dir in sorted(args.extensions_root.iterdir()):
        if not ext_dir.is_dir():
            continue
        manifest_path = ext_dir / "ragent-ext.toml"
        if not manifest_path.is_file():
            continue
        if args.only and ext_dir.name != args.only:
            continue

        matched += 1
        with manifest_path.open("rb") as f:
            manifest = tomllib.load(f)

        pkg = manifest["package"]
        name = pkg["name"]
        version = args.version_override.strip() or pkg["version"]
        parse_semver(version)
        kind = pkg.get("kind", "session_wasm")
        wit_version = pkg.get("wit_version", "^1.0.0")
        description = pkg.get("description", "")

        wasm_rel = pkg.get("wasm_file") or f"target/wasm32-wasip2/release/ragent_{name}_extension.wasm"
        wasm_src = ext_dir / wasm_rel
        if not wasm_src.is_file():
            cargo_target_dir = os.environ.get("CARGO_TARGET_DIR", "").strip()
            if cargo_target_dir:
                alt = Path(cargo_target_dir) / "wasm32-wasip2" / "release" / Path(wasm_rel).name
                if alt.is_file():
                    wasm_src = alt
        if not wasm_src.is_file():
            raise FileNotFoundError(f"missing compiled wasm artifact for '{name}': {wasm_src}")

        digest = sha256_file(wasm_src)
        size_bytes = wasm_src.stat().st_size
        blob_filename = f"{name}-{version}.wasm"
        sha_line = f"{digest}  {blob_filename}\n"

        if args.artifacts_dir is not None:
            shutil.copy2(wasm_src, args.artifacts_dir / blob_filename)
            (args.artifacts_dir / f"{blob_filename}.sha256").write_text(sha_line, encoding="utf-8")

        if args.stage_only:
            continue

        if should_copy_blobs and blobs_dir is not None:
            shutil.copy2(wasm_src, blobs_dir / blob_filename)
            (blobs_dir / f"{blob_filename}.sha256").write_text(sha_line, encoding="utf-8")
            copied_blobs.add(blob_filename)
            copied_blobs.add(f"{blob_filename}.sha256")

        assert packages_dir is not None
        pkg_json_path = packages_dir / f"{name}.json"
        if pkg_json_path.is_file():
            pkg_json = json.loads(pkg_json_path.read_text(encoding="utf-8"))
        else:
            pkg_json = {
                "name": name,
                "kind": kind,
                "description": description,
                "latest": version,
                "versions": {},
            }

        pkg_json["kind"] = kind
        pkg_json["description"] = description
        versions = pkg_json.setdefault("versions", {})

        defaults = manifest.get("defaults", {})
        security = manifest.get("security", {})
        if blob_filename in release_assets:
            wasm_url = release_assets[blob_filename]
        elif args.github_release_assets is not None and (release_assets or not wasm_base_url):
            raise KeyError(
                f"asset '{blob_filename}' missing from --github-release-assets '{args.github_release_assets}'"
            )
        elif wasm_base_url:
            wasm_url = f"{wasm_base_url}/{blob_filename}"
        elif args.relative_urls or not base_url:
            wasm_url = f"blobs/{blob_filename}"
        else:
            wasm_url = f"{base_url}/blobs/{blob_filename}"

        versions[version] = {
            "wit_version": wit_version,
            "wasm_url": wasm_url,
            "mirrors": [],
            "sha256": digest,
            "size_bytes": size_bytes,
            "yanked": False,
            "defaults": {
                "enabled": defaults.get("enabled", True),
                "config": defaults.get("config", {}),
            },
            "security": {
                "permissions_hint": security.get("permissions_hint", {}),
            },
        }

        non_yanked = [v for v, meta in versions.items() if not meta.get("yanked", False)]
        latest = max(non_yanked or list(versions.keys()), key=parse_semver)
        pkg_json["latest"] = latest
        pkg_json_path.write_text(json.dumps(pkg_json, indent=2, sort_keys=True) + "\n", encoding="utf-8")

        extensions_index[name] = {
            "latest": latest,
            "kind": kind,
            "description": description,
            "package_path": f"packages/{name}.json",
        }

    if args.only and matched == 0:
        raise FileNotFoundError(
            f"extension '{args.only}' with ragent-ext.toml not found under '{args.extensions_root}'"
        )

    if args.stage_only:
        print(f"Staged {matched} extension artifact(s) into {args.artifacts_dir}")
        return

    assert args.out_dir is not None and index_path is not None
    if args.prune_unreferenced_blobs:
        pruned = prune_unreferenced_blobs(args.out_dir, base_url, copied_blobs)
        if pruned:
            print(f"Pruned {pruned} unreferenced blob file(s) from {args.out_dir / 'blobs'}")

    index_payload = {
        "schema_version": repo_cfg.get("schema_version", 1),
        "repo": {
            "name": repo_meta["name"],
            "description": repo_meta.get("description", ""),
            "homepage": repo_meta.get("homepage"),
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "extensions": dict(sorted(extensions_index.items())),
    }
    index_path.write_text(json.dumps(index_payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # Emit L4 sample collection file for easy `ragents ext repo import-collection`
    index_url_for_collection = f"{base_url}/index.json" if base_url else "index.json"
    collection_toml = (
        "schema_version = 1\n\n"
        "[[repositories]]\n"
        f'name = "{repo_meta["name"]}"\n'
        f'index_url = "{index_url_for_collection}"\n'
        "enabled = true\n"
    )
    (args.out_dir / "collection.toml").write_text(collection_toml, encoding="utf-8")
    print(f"Updated static extension registry at {args.out_dir} ({len(extensions_index)} extensions)")


if __name__ == "__main__":
    main()
