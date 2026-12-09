#!/usr/bin/env python3
"""Unit tests for generate_release_evidence.py."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from scripts.generate_release_evidence import EvidenceError, generate_evidence


VERSION = "v1.2.3-rc.1"
SOURCE_SHA = "a" * 40
PLAN_SHA256 = "b" * 64
DIGESTS = {
    "apiserver": "sha256:" + "1" * 64,
    "processor": "sha256:" + "2" * 64,
    "gc": "sha256:" + "3" * 64,
}


class GenerateReleaseEvidenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.release_dir = self.root / "release"
        self.release_dir.mkdir()
        self.image_metadata = self.root / "image-metadata.json"
        self.dependencies = self.release_dir / "go-modules.json"
        self.dependencies.write_text(
            json.dumps(
                [
                    {"Path": "github.com/llm-d/llm-d-batch-gateway"},
                    {
                        "Path": "example.com/dependency",
                        "Version": "v1.0.0",
                        "Sum": "h1:example",
                    },
                ]
            ),
            encoding="utf-8",
        )
        self._write_release_bundle()

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def _write_release_bundle(self) -> None:
        filenames = {
            f"batch-gateway-{component}-linux-{architecture}.tar.gz"
            for component in ("apiserver", "processor", "gc")
            for architecture in ("amd64", "arm64")
        }
        filenames.add("batch-gateway-1.2.3-rc.1.tgz")
        sums = []
        for filename in sorted(filenames):
            payload = f"contents of {filename}".encode()
            (self.release_dir / filename).write_bytes(payload)
            sums.append(f"{hashlib.sha256(payload).hexdigest()}  {filename}")
        (self.release_dir / "SHA256SUMS").write_text(
            "\n".join(sums) + "\n", encoding="utf-8"
        )

    def _generate(self) -> dict:
        return generate_evidence(
            repository="llm-d/llm-d-batch-gateway",
            version=VERSION,
            source_sha=SOURCE_SHA,
            plan_sha256=PLAN_SHA256,
            mode="dry-run",
            release_dir=self.release_dir,
            image_metadata=self.image_metadata,
            dependencies=self.dependencies,
            workflow_run_url="https://github.com/llm-d/llm-d-batch-gateway/actions/runs/1",
        )

    def test_complete_evidence_records_artifacts_and_dependencies(self) -> None:
        self.image_metadata.write_text(
            json.dumps(
                {
                    target: {"containerimage.digest": digest}
                    for target, digest in DIGESTS.items()
                }
            ),
            encoding="utf-8",
        )

        evidence = self._generate()

        self.assertEqual(evidence["evidence_status"], "complete")
        self.assertFalse(evidence["published"])
        self.assertEqual(len(evidence["artifacts"]), 10)
        images = [item for item in evidence["artifacts"] if item["kind"] == "image"]
        self.assertEqual({item["digest"] for item in images}, set(DIGESTS.values()))
        self.assertEqual(
            evidence["dependencies"]["modules"][1]["version"], "v1.0.0"
        )

    def test_missing_image_digests_are_reported_as_partial(self) -> None:
        self.image_metadata.write_text("{}\n", encoding="utf-8")

        evidence = self._generate()

        self.assertEqual(evidence["evidence_status"], "partial")
        images = [item for item in evidence["artifacts"] if item["kind"] == "image"]
        self.assertTrue(all(item["digest"] is None for item in images))
        self.assertTrue(all(item["state"] == "built-not-published" for item in images))

    def test_checksum_mismatch_is_rejected(self) -> None:
        self.image_metadata.write_text("{}\n", encoding="utf-8")
        artifact = self.release_dir / "batch-gateway-apiserver-linux-amd64.tar.gz"
        artifact.write_text("tampered", encoding="utf-8")

        with self.assertRaisesRegex(EvidenceError, "checksum mismatch"):
            self._generate()


if __name__ == "__main__":
    unittest.main()
