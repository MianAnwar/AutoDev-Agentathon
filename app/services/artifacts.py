import asyncio
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import boto3

from app.config import get_settings


@dataclass(frozen=True)
class StoredArtifact:
    key: str
    sha256: str
    size_bytes: int


class ArtifactStore:
    """Writes immutable run artifacts to local storage or an S3-compatible bucket."""

    def __init__(self) -> None:
        self.settings = get_settings()

    @staticmethod
    def _safe_name(name: str) -> str:
        cleaned = Path(name).name
        if not cleaned or not re.fullmatch(r"[A-Za-z0-9_.-]{1,180}", cleaned):
            raise ValueError("Invalid artifact name")
        return cleaned

    def _put_sync(self, run_id: str, name: str, content: bytes, media_type: str) -> StoredArtifact:
        safe_name = self._safe_name(name)
        digest = hashlib.sha256(content).hexdigest()
        if self.settings.artifact_backend == "s3":
            key = f"{self.settings.artifact_s3_prefix.strip('/')}/{run_id}/{safe_name}"
            client = boto3.client("s3")
            client.put_object(
                Bucket=self.settings.artifact_s3_bucket,
                Key=key,
                Body=content,
                ContentType=media_type,
                ServerSideEncryption="AES256",
                Metadata={"sha256": digest, "run-id": run_id},
            )
            return StoredArtifact(key=key, sha256=digest, size_bytes=len(content))

        root = self.settings.artifact_local_root.resolve()
        destination = (root / run_id / safe_name).resolve()
        if not destination.is_relative_to(root):
            raise ValueError("Artifact path escaped storage root")
        destination.parent.mkdir(parents=True, exist_ok=True)
        temp = destination.with_suffix(destination.suffix + ".tmp")
        temp.write_bytes(content)
        temp.replace(destination)
        return StoredArtifact(key=str(destination), sha256=digest, size_bytes=len(content))

    def _get_sync(self, key: str) -> bytes:
        if self.settings.artifact_backend == "s3":
            response = boto3.client("s3").get_object(Bucket=self.settings.artifact_s3_bucket, Key=key)
            return response["Body"].read()
        path = Path(key).resolve()
        root = self.settings.artifact_local_root.resolve()
        if not path.is_relative_to(root):
            raise ValueError("Artifact path escaped storage root")
        return path.read_bytes()

    async def put(self, run_id: str, name: str, content: bytes, media_type: str) -> StoredArtifact:
        return await asyncio.to_thread(self._put_sync, run_id, name, content, media_type)

    async def get(self, key: str) -> bytes:
        return await asyncio.to_thread(self._get_sync, key)


artifact_store = ArtifactStore()
