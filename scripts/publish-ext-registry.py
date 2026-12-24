#!/usr/bin/env python3
import argparse
import hashlib
import json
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


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build/update static 4-layer ragents extension registry directory"
    )
    parser.add_argument("--extensions-root", type=Path, required=True)
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument(
        "--base-url",
        type=str,
        default="",
        help="Public base URL (e.g. https://rikaaa0928.github.io/ragents). Omit for relative blobs/... URLs.",
    )
    parser.add_argument(
        "--relative-urls",
        action="store_true",
        help="Emit relative 'blobs/<name>-<version>.wasm' URLs in packages/*.json regardless of --base-url",
    )
    parser.add_argument("--only", type=str, default="", help="Optional single extension dir name")
    parser.add_argument("--version-override", type=str, default="", help="Optional SemVer override (e.g. from tag ext/shell-v0.2.0)")
    args = parser.parse_args()

    repo_toml_path = args.extensions_root / "ragents-repo.toml"
    with repo_toml_path.open("rb") as f:
        repo_cfg = tomllib.load(f)

    repo_meta = repo_cfg["repo"]
    out_dir = args.out_dir
    packages_dir = out_dir / "packages"
    blobs_dir = out_dir / "blobs"
    packages_dir.mkdir(parents=True, exist_ok=True)
    blobs_dir.mkdir(parents=True, exist_ok=True)

    base_url = args.base_url.rstrip("/")

    # Load existing index if present so single-extension tags preserve other packages
    index_path = out_dir / "index.json"
    if index_path.is_file():
        existing_index = json.loads(index_path.read_text(encoding="utf-8"))
        extensions_index = existing_index.get("extensions", {})
    else:
        extensions_index = {}

    for ext_dir in sorted(args.extensions_root.iterdir()):
        if not ext_dir.is_dir():
            continue
        manifest_path = ext_dir / "ragent-ext.toml"
        if not manifest_path.is_file():
            continue
        if args.only and ext_dir.name != args.only:
            continue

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
            raise FileNotFoundError(f"missing compiled wasm artifact for '{name}': {wasm_src}")

        digest = sha256_file(wasm_src)
        size_bytes = wasm_src.stat().st_size
        blob_filename = f"{name}-{version}.wasm"
        blob_dst = blobs_dir / blob_filename
        shutil.copy2(wasm_src, blob_dst)
        (blobs_dir / f"{blob_filename}.sha256").write_text(
            f"{digest}  {blob_filename}\n", encoding="utf-8"
        )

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
        wasm_url = (
            f"blobs/{blob_filename}"
            if (args.relative_urls or not base_url)
            else f"{base_url}/blobs/{blob_filename}"
        )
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
    (out_dir / "collection.toml").write_text(collection_toml, encoding="utf-8")
    print(f"Updated static extension registry at {out_dir} ({len(extensions_index)} extensions)")


if __name__ == "__main__":
    main()
