#!/usr/bin/env python3
"""Download and SHA-256 verify ragents, ragents-chat, and offline WASM registries for Docker builds."""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import pathlib
import stat
import sys
import tarfile
import urllib.parse
import urllib.request

ARCH_MAP = {
    "amd64": ("amd64", "x86_64-musl"),
    "x86_64": ("amd64", "x86_64-musl"),
    "arm64": ("arm64", "aarch64-musl"),
    "aarch64": ("arm64", "aarch64-musl"),
}


def http_get_bytes(url: str, github_token: str | None = None) -> bytes:
    headers = {"User-Agent": "ragents-acp-docker-stage/1.0"}
    if github_token and "api.github.com" in url:
        headers["Authorization"] = f"Bearer {github_token}"
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=120) as resp:
        return resp.read()


def http_get_json(url: str, github_token: str | None = None) -> dict | list:
    return json.loads(http_get_bytes(url, github_token=github_token).decode("utf-8"))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest().lower()


def resolve_release(
    repo: str,
    requested_tag: str,
    required_asset: str,
    github_token: str | None,
) -> dict:
    tag = requested_tag.strip()
    if tag and tag.lower() != "latest":
        url = f"https://api.github.com/repos/{repo}/releases/tags/{urllib.parse.quote(tag)}"
        rel = http_get_json(url, github_token=github_token)
        if not isinstance(rel, dict):
            raise RuntimeError(f"Unexpected release response for {repo}@{tag}")
        return rel

    url = f"https://api.github.com/repos/{repo}/releases?per_page=30"
    releases = http_get_json(url, github_token=github_token)
    if not isinstance(releases, list):
        raise RuntimeError(f"Unexpected releases list response for {repo}")
    for rel in releases:
        if rel.get("draft"):
            continue
        rel_tag = rel.get("tag_name", "")
        if rel_tag.startswith("ext/"):
            continue
        asset_names = {a.get("name") for a in rel.get("assets", [])}
        if required_asset in asset_names:
            return rel
    raise RuntimeError(
        f"No non-draft release in {repo} found containing asset '{required_asset}'"
    )


def download_verified_tar_binaries(
    rel: dict,
    archive_name: str,
    expected_bins: list[str],
    dest_dir: pathlib.Path,
    github_token: str | None,
) -> str:
    assets = {a["name"]: a["browser_download_url"] for a in rel.get("assets", [])}
    if archive_name not in assets:
        raise RuntimeError(
            f"Missing asset '{archive_name}' in release {rel.get('tag_name')}"
        )
    sha_asset = f"{archive_name}.sha256"
    if sha_asset not in assets:
        raise RuntimeError(
            f"Missing checksum asset '{sha_asset}' in release {rel.get('tag_name')}"
        )

    tar_bytes = http_get_bytes(assets[archive_name], github_token=github_token)
    sha_text = http_get_bytes(assets[sha_asset], github_token=github_token).decode("utf-8")
    expected_sha = sha_text.strip().split()[0].lower()
    actual_sha = sha256_hex(tar_bytes)
    if actual_sha != expected_sha:
        raise RuntimeError(
            f"SHA-256 mismatch for {archive_name}: expected {expected_sha}, got {actual_sha}"
        )

    dest_dir.mkdir(parents=True, exist_ok=True)
    extracted: set[str] = set()
    with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:gz") as tf:
        for member in tf.getmembers():
            if not member.isfile():
                continue
            name = pathlib.Path(member.name).name
            if name in expected_bins:
                f = tf.extractfile(member)
                if f is None:
                    continue
                out_path = dest_dir / name
                out_path.write_bytes(f.read())
                os.chmod(
                    out_path,
                    stat.S_IRWXU | stat.S_IRGRP | stat.S_IXGRP | stat.S_IROTH | stat.S_IXOTH,
                )
                extracted.add(name)

    missing = set(expected_bins) - extracted
    if missing:
        raise RuntimeError(
            f"Archive {archive_name} missing expected binaries: {sorted(missing)}"
        )
    return str(rel.get("tag_name"))


def stage_offline_wasm_registry(
    repo_name: str,
    base_url: str,
    registry_root: pathlib.Path,
    container_registry_prefix: str = "/opt/ragents/registry",
) -> None:
    base = base_url.rstrip("/") + "/"
    index_url = urllib.parse.urljoin(base, "index.json")
    index = http_get_json(index_url)
    if not isinstance(index, dict):
        raise RuntimeError(f"Invalid index JSON from {index_url}")

    out_repo = registry_root / repo_name
    out_pkgs = out_repo / "packages"
    out_blobs = out_repo / "blobs"
    out_pkgs.mkdir(parents=True, exist_ok=True)
    out_blobs.mkdir(parents=True, exist_ok=True)

    extensions = index.get("extensions", {})
    for ext_id, ext_meta in extensions.items():
        pkg_rel = ext_meta["package_path"]
        pkg_url = urllib.parse.urljoin(base, pkg_rel)
        pkg = http_get_json(pkg_url)
        if not isinstance(pkg, dict):
            raise RuntimeError(f"Invalid package JSON from {pkg_url}")

        versions = pkg.get("versions", {})
        for ver_str, ver_meta in versions.items():
            if ver_meta.get("yanked"):
                continue
            orig_wasm_url = urllib.parse.urljoin(pkg_url, ver_meta["wasm_url"])
            expected_sha = ver_meta["sha256"].strip().lower()
            blob_path = out_blobs / f"{expected_sha}.wasm"

            if not blob_path.is_file() or sha256_hex(blob_path.read_bytes()) != expected_sha:
                wasm_bytes = http_get_bytes(orig_wasm_url)
                actual_sha = sha256_hex(wasm_bytes)
                if actual_sha != expected_sha:
                    raise RuntimeError(
                        f"WASM SHA-256 mismatch for {repo_name}:{ext_id}@{ver_str} "
                        f"({orig_wasm_url}): expected {expected_sha}, got {actual_sha}"
                    )
                blob_path.write_bytes(wasm_bytes)

            mirrors = list(ver_meta.get("mirrors") or [])
            if orig_wasm_url.startswith(("http://", "https://")) and orig_wasm_url not in mirrors:
                mirrors.insert(0, orig_wasm_url)
            ver_meta["mirrors"] = mirrors
            ver_meta["wasm_url"] = (
                f"file://{container_registry_prefix.rstrip('/')}/{repo_name}/blobs/{expected_sha}.wasm"
            )

        out_pkg_path = out_repo / pkg_rel
        out_pkg_path.parent.mkdir(parents=True, exist_ok=True)
        out_pkg_path.write_text(json.dumps(pkg, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    (out_repo / "index.json").write_text(
        json.dumps(index, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(
        f"[stage] Staged offline WASM registry '{repo_name}' ({len(extensions)} extensions)",
        file=sys.stderr,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", required=True, help="Target architecture (amd64|arm64|x86_64|aarch64)")
    parser.add_argument("--out", required=True, type=pathlib.Path, help="Output staging directory")
    parser.add_argument(
        "--ragents-tag",
        default=os.environ.get("RAGENTS_VERSION", "latest"),
        help="ragents GitHub release tag or 'latest'",
    )
    parser.add_argument(
        "--ragents-chat-tag",
        default=os.environ.get("RAGENTS_CHAT_VERSION", "latest"),
        help="ragents-chat GitHub release tag or 'latest'",
    )
    parser.add_argument(
        "--default-registry-url",
        default=os.environ.get("RAGENTS_EXT_INDEX_BASE", "https://rikaaa0928.github.io/ragents"),
    )
    parser.add_argument(
        "--chatroom-registry-url",
        default=os.environ.get("RAGENTS_CHAT_EXT_INDEX_BASE", "https://rikaaa0928.github.io/ragents-chat"),
    )
    parser.add_argument("--skip-registry", action="store_true", help="Skip staging WASM registries")
    args = parser.parse_args()

    norm = ARCH_MAP.get(args.arch.lower())
    if not norm:
        raise SystemExit(f"Unsupported arch '{args.arch}', expected one of {sorted(ARCH_MAP)}")
    docker_arch, musl_arch = norm
    github_token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or None

    bin_dir = args.out / "bin" / docker_arch
    ragents_archive = f"ragents-linux-{musl_arch}.tar.gz"
    ragents_rel = resolve_release("rikaaa0928/ragents", args.ragents_tag, ragents_archive, github_token)
    ragents_ver = download_verified_tar_binaries(
        ragents_rel,
        ragents_archive,
        ["ragents", "ragents-core-worker"],
        bin_dir,
        github_token,
    )
    print(f"[stage] ragents ({docker_arch}): {ragents_ver}", file=sys.stderr)

    chat_archive = f"ragents-chat-linux-{musl_arch}.tar.gz"
    chat_rel = resolve_release(
        "rikaaa0928/ragents-chat", args.ragents_chat_tag, chat_archive, github_token
    )
    chat_ver = download_verified_tar_binaries(
        chat_rel,
        chat_archive,
        ["ragents-chat"],
        bin_dir,
        github_token,
    )
    print(f"[stage] ragents-chat ({docker_arch}): {chat_ver}", file=sys.stderr)

    if not args.skip_registry:
        reg_root = args.out / "registry"
        stage_offline_wasm_registry("default", args.default_registry_url, reg_root)
        stage_offline_wasm_registry("chatroom", args.chatroom_registry_url, reg_root)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
