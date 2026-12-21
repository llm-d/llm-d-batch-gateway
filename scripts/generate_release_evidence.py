#!/usr/bin/env python3
"""Generate machine-readable evidence for a Batch Gateway release rehearsal."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any


SOURCE_SHA_PATTERN = re.compile(r"^[0-9a-f]{40}$")
SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
IMAGE_DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
VERSION_PATTERN = re.compile(
    r"^v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:-rc\.[1-9][0-9]*)?$"
)

IMAGE_TARGETS = {
    "apiserver": "ghcr.io/llm-d/batch-gateway-apiserver",
    "processor": "ghcr.io/llm-d/batch-gateway-processor",
    "gc": "ghcr.io/llm-d/batch-gateway-gc",
}
BINARY_COMPONENTS = ("apiserver", "processor", "gc")
BINARY_ARCHITECTURES = ("amd64", "arm64")


class EvidenceError(ValueError):
    """Raised when release evidence is missing or inconsistent."""


def file_sha256(path: Path) -> str:
    """Return the lowercase SHA-256 digest for a file."""
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def expected_release_files(version: str) -> set[str]:
    """Return the complete binary and chart bundle expected for a rehearsal."""
    files = {
        f"batch-gateway-{component}-linux-{architecture}.tar.gz"
        for component in BINARY_COMPONENTS
        for architecture in BINARY_ARCHITECTURES
    }
    files.add(f"batch-gateway-{version.removeprefix('v')}.tgz")
    return files


def read_release_artifacts(release_dir: Path, version: str) -> list[dict[str, Any]]:
    """Verify SHA256SUMS and return evidence for every packaged artifact."""
    sums_path = release_dir / "SHA256SUMS"
    try:
        lines = sums_path.read_text(encoding="utf-8").splitlines()
    except OSError as error:
        raise EvidenceError(f"cannot read {sums_path}: {error}") from error

    artifacts: list[dict[str, Any]] = []
    recorded_files: set[str] = set()
    for line_number, line in enumerate(lines, start=1):
        if not line.strip():
            continue
        parts = line.split(maxsplit=1)
        if len(parts) != 2 or not SHA256_PATTERN.fullmatch(parts[0]):
            raise EvidenceError(f"SHA256SUMS line {line_number} is malformed")
        expected_digest, filename = parts
        filename = filename.lstrip("*")
        if Path(filename).name != filename:
            raise EvidenceError(f"SHA256SUMS line {line_number} has an unsafe filename")
        if filename in recorded_files:
            raise EvidenceError(f"SHA256SUMS contains duplicate entry {filename!r}")

        artifact_path = release_dir / filename
        if not artifact_path.is_file():
            raise EvidenceError(f"release artifact is missing: {filename}")
        actual_digest = file_sha256(artifact_path)
        if actual_digest != expected_digest:
            raise EvidenceError(
                f"checksum mismatch for {filename}: expected {expected_digest}, "
                f"calculated {actual_digest}"
            )

        if filename.endswith(".tar.gz"):
            kind = "binary"
        elif filename.endswith(".tgz"):
            kind = "chart"
        else:
            kind = "file"
        artifacts.append(
            {
                "kind": kind,
                "name": filename,
                "digest": f"sha256:{actual_digest}",
                "state": "packaged-not-published",
            }
        )
        recorded_files.add(filename)

    missing = sorted(expected_release_files(version) - recorded_files)
    if missing:
        raise EvidenceError(
            "release bundle is incomplete; missing checksum entries: " + ", ".join(missing)
        )
    return sorted(artifacts, key=lambda artifact: artifact["name"])


def read_image_artifacts(
    metadata_path: Path, version: str, mode: str
) -> tuple[list[dict[str, Any]], str]:
    """Return image evidence and the digest of the raw Buildx metadata."""
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except OSError as error:
        raise EvidenceError(f"cannot read {metadata_path}: {error}") from error
    except json.JSONDecodeError as error:
        raise EvidenceError(f"cannot parse {metadata_path}: {error}") from error
    if not isinstance(metadata, dict):
        raise EvidenceError("image build metadata must be a JSON object")

    artifacts: list[dict[str, Any]] = []
    for target, image_name in IMAGE_TARGETS.items():
        target_metadata = metadata.get(target, {})
        if not isinstance(target_metadata, dict):
            raise EvidenceError(f"image metadata for {target} must be an object")
        digest = target_metadata.get("containerimage.digest")
        if digest is not None and (
            not isinstance(digest, str) or not IMAGE_DIGEST_PATTERN.fullmatch(digest)
        ):
            raise EvidenceError(f"image metadata for {target} has an invalid digest")
        artifacts.append(
            {
                "kind": "image",
                "name": f"{image_name}:{version}",
                "digest": digest,
                "platforms": ["linux/amd64", "linux/arm64"],
                "state": "built-not-published" if mode == "dry-run" else "published",
            }
        )
    return artifacts, file_sha256(metadata_path)


def _module_record(module: dict[str, Any]) -> dict[str, Any]:
    """Keep the stable identity fields from one `go list -m -json` record."""
    path = module.get("Path")
    if not isinstance(path, str) or not path:
        raise EvidenceError("Go module record is missing Path")
    record: dict[str, Any] = {"path": path}
    for source, destination in (("Version", "version"), ("Sum", "sum")):
        value = module.get(source)
        if value is not None:
            if not isinstance(value, str):
                raise EvidenceError(f"Go module {path!r} has invalid {source}")
            record[destination] = value
    replacement = module.get("Replace")
    if replacement is not None:
        if not isinstance(replacement, dict):
            raise EvidenceError(f"Go module {path!r} has invalid Replace")
        record["replace"] = _module_record(replacement)
    return record


def read_dependencies(path: Path) -> dict[str, Any]:
    """Return the exact Go module graph and its source-file digest."""
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise EvidenceError(f"cannot read {path}: {error}") from error
    except json.JSONDecodeError as error:
        raise EvidenceError(f"cannot parse {path}: {error}") from error
    if not isinstance(document, list) or not document:
        raise EvidenceError("Go dependency graph must be a non-empty JSON array")
    modules = []
    for module in document:
        if not isinstance(module, dict):
            raise EvidenceError("each Go module record must be an object")
        modules.append(_module_record(module))
    return {
        "format": "go-module-graph",
        "file": path.name,
        "digest": f"sha256:{file_sha256(path)}",
        "modules": modules,
    }


def generate_evidence(
    *,
    repository: str,
    version: str,
    source_sha: str,
    plan_sha256: str,
    mode: str,
    release_dir: Path,
    image_metadata: Path,
    dependencies: Path,
    workflow_run_url: str,
) -> dict[str, Any]:
    """Build and validate the release evidence document."""
    if not VERSION_PATTERN.fullmatch(version):
        raise EvidenceError(
            "version must match vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N"
        )
    if not SOURCE_SHA_PATTERN.fullmatch(source_sha):
        raise EvidenceError("source SHA must contain 40 lowercase hexadecimal characters")
    if not SHA256_PATTERN.fullmatch(plan_sha256):
        raise EvidenceError("plan SHA-256 must contain 64 lowercase hexadecimal characters")
    if mode not in {"dry-run", "release"}:
        raise EvidenceError("mode must be dry-run or release")

    file_artifacts = read_release_artifacts(release_dir, version)
    image_artifacts, metadata_digest = read_image_artifacts(
        image_metadata, version, mode
    )
    all_images_have_digests = all(
        artifact["digest"] is not None for artifact in image_artifacts
    )
    return {
        "schema_version": 1,
        "repository": repository,
        "version": version,
        "source_sha": source_sha,
        "plan_sha256": plan_sha256,
        "mode": mode,
        "published": mode == "release",
        "workflow_run_url": workflow_run_url,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "evidence_status": "complete" if all_images_have_digests else "partial",
        "artifacts": file_artifacts + image_artifacts,
        "image_build_metadata_digest": f"sha256:{metadata_digest}",
        "dependencies": read_dependencies(dependencies),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--mode", choices=("dry-run", "release"), required=True)
    parser.add_argument("--release-dir", type=Path, required=True)
    parser.add_argument("--image-metadata", type=Path, required=True)
    parser.add_argument("--dependencies", type=Path, required=True)
    parser.add_argument("--workflow-run-url", required=True)
    parser.add_argument("--output", type=Path, required=True)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        evidence = generate_evidence(
            repository=args.repository,
            version=args.version,
            source_sha=args.source_sha,
            plan_sha256=args.plan_sha256,
            mode=args.mode,
            release_dir=args.release_dir,
            image_metadata=args.image_metadata,
            dependencies=args.dependencies,
            workflow_run_url=args.workflow_run_url,
        )
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(evidence, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
    except (EvidenceError, OSError) as error:
        print(f"error: {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
