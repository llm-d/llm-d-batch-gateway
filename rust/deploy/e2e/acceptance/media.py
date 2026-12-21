"""Audio clip, media references and signed GCS URLs of the media scenarios."""

from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import tempfile
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

ENDPOINT = "/v1/audio/transcriptions"
CLIP_URL = (
    "https://raw.githubusercontent.com/ggml-org/whisper.cpp/c331e9ca30b539cb5104150cabd654b6d6cd011c/samples/jfk.wav"
)
CLIP_SHA256 = "59dfb9a4acb36fe2a2affc14bacbee2920ff435cb13cc314a08c13f66ba7860e"
CLIP_WORDS = "your country can do for you"
GCS_HOST = "storage.googleapis.com"
UNREAL_SIGNATURE = hashlib.sha256(b"batch-gateway-e2e").hexdigest() * 8


def fetch_clip() -> bytes:
    """A public domain recording of Kennedy's inaugural address, or ValueError when it is not the pinned one."""
    with urllib.request.urlopen(CLIP_URL, timeout=60) as response:
        clip = bytes(response.read())
    if hashlib.sha256(clip).hexdigest() != CLIP_SHA256:
        raise ValueError(f"{CLIP_URL} does not have the pinned checksum")
    return clip


def data_url(clip: bytes) -> str:
    """`clip` as a base64 data URL."""
    return f"data:audio/wav;base64,{base64.b64encode(clip).decode()}"


def object_key(tenant: str, file_id: str) -> str:
    """The byte store key of the .wav file `file_id` of `tenant`."""
    return f"t-{hashlib.sha256(tenant.encode()).hexdigest()[:61]}/{file_id}.wav"


def line(custom_id: str, model: str, file: str) -> str:
    """One transcription request line for `file`."""
    body = {"model": model, "file": file, "language": "en", "response_format": "json"}
    return json.dumps({"custom_id": custom_id, "method": "POST", "url": ENDPOINT, "body": body})


def _query(service_account: str, now: datetime, lifetime: int) -> tuple[str, str]:
    """The credential scope and the unsigned V4 query string."""
    scope = f"{now:%Y%m%d}/auto/storage/goog4_request"
    parameters = {
        "X-Goog-Algorithm": "GOOG4-RSA-SHA256",
        "X-Goog-Credential": f"{service_account}/{scope}",
        "X-Goog-Date": f"{now:%Y%m%dT%H%M%SZ}",
        "X-Goog-Expires": str(lifetime),
        "X-Goog-SignedHeaders": "host",
    }
    return scope, urllib.parse.urlencode(parameters, quote_via=urllib.parse.quote, safe="")


def unreal_url(lifetime: int) -> str:
    """A well-formed signed URL of no object, for lines the gateway must refuse before anything fetches it."""
    _, query = _query("e2e@example.iam.gserviceaccount.com", datetime.now(UTC), lifetime)
    return f"https://{GCS_HOST}/batch-gateway-e2e/clip.wav?{query}&X-Goog-Signature={UNREAL_SIGNATURE}"


@dataclass(frozen=True)
class Signer:
    """Signs URLs of `bucket` as `service_account` with the caller's gcloud login."""

    bucket: str
    service_account: str

    def upload(self, name: str, content: bytes) -> None:
        """Store `content` as object `name`."""
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / name
            path.write_bytes(content)
            _gcloud("storage", "cp", str(path), f"gs://{self.bucket}/{name}")

    def url(self, name: str, lifetime: int) -> str:
        """A V4 signed GET URL of object `name`, valid for `lifetime` seconds."""
        now = datetime.now(UTC)
        scope, query = _query(self.service_account, now, lifetime)
        path = f"/{self.bucket}/{urllib.parse.quote(name)}"
        canonical = f"GET\n{path}\n{query}\nhost:{GCS_HOST}\n\nhost\nUNSIGNED-PAYLOAD"
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        with tempfile.TemporaryDirectory() as directory:
            unsigned, signed = Path(directory) / "unsigned", Path(directory) / "signed"
            unsigned.write_text(f"GOOG4-RSA-SHA256\n{now:%Y%m%dT%H%M%SZ}\n{scope}\n{digest}")
            _gcloud(
                "iam", "service-accounts", "sign-blob", str(unsigned), str(signed),
                f"--iam-account={self.service_account}",
            )  # fmt: skip
            signature = signed.read_bytes().hex()
        return f"https://{GCS_HOST}{path}?{query}&X-Goog-Signature={signature}"


def signature_of(url: str) -> str:
    """The signature in a signed URL."""
    return urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["X-Goog-Signature"][0]


def _gcloud(*args: str) -> None:
    """Run gcloud, or raise ValueError with its message."""
    done = subprocess.run(["gcloud", "--quiet", *args], capture_output=True, text=True, timeout=120, check=False)
    if done.returncode != 0:
        raise ValueError(f"gcloud {' '.join(args[:3])}: {done.stderr.strip()[-500:]}")


@dataclass(frozen=True)
class MediaResult:
    """One line of the output or error file of a transcription batch."""

    status_code: int | None
    text: str
    error_code: str | None
    error_message: str


def parse_results(text: str) -> dict[str, MediaResult]:
    """The lines of an output or error file by custom_id, or ValueError when one repeats."""
    results: dict[str, MediaResult] = {}
    for raw in text.splitlines():
        parsed = json.loads(raw)
        response, error = parsed.get("response") or {}, parsed.get("error") or {}
        custom_id = str(parsed["custom_id"])
        if custom_id in results:
            raise ValueError(f"custom_id {custom_id} repeats")
        results[custom_id] = MediaResult(
            status_code=response.get("status_code"),
            text=str((response.get("body") or {}).get("text", "")),
            error_code=error.get("code"),
            error_message=str(error.get("message", "")),
        )
    return results
