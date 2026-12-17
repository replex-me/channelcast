"""boto3 기반 S3 호환 임시 미디어 스테이징 (AWS S3 → Cloudflare R2 설정 1줄 전환)."""
from __future__ import annotations

import mimetypes
from contextlib import suppress
from pathlib import Path
from typing import Any, Protocol

import boto3

from .contracts import MediaHostingConfig


class MediaHost(Protocol):
    def stage(self, local_path: Path, key_prefix: str) -> str: ...
    def cleanup(self) -> None: ...


class S3CompatibleMediaHost:
    """AWS S3 및 Cloudflare R2(endpointUrl 지정) 공용 Presigned URL 스테이징 어댑터.

    기본적으로 S3 버킷 1일 Lifecycle 자동 만료에 맡겨 비동기 인코딩(fb_reel) 중 삭제 경합을 방지한다.
    """

    def __init__(self, cfg: MediaHostingConfig, client: Any | None = None) -> None:
        self.cfg = cfg
        self.bucket = cfg.bucket
        self.prefix = cfg.prefix.strip("/")
        self.presign_expiry_sec = cfg.presignExpirySec
        self.auto_cleanup = cfg.autoCleanupAfterPublish
        self._uploaded_keys: list[str] = []
        self._client = client

    def _get_client(self) -> Any:
        if self._client is None:
            kwargs: dict[str, Any] = {"region_name": self.cfg.region}
            if self.cfg.endpointUrl:
                kwargs["endpoint_url"] = self.cfg.endpointUrl
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def stage(self, local_path: Path, key_prefix: str) -> str:
        if not self.bucket:
            raise RuntimeError("mediaHosting.bucket이 설정되지 않았습니다.")
        key = f"{self.prefix}/{key_prefix}/{local_path.name}" if self.prefix else f"{key_prefix}/{local_path.name}"
        content_type, _ = mimetypes.guess_type(local_path.name)
        extra_args = {"ContentType": content_type} if content_type else {}
        client = self._get_client()
        client.upload_file(str(local_path), self.bucket, key, ExtraArgs=extra_args or None)
        self._uploaded_keys.append(key)
        url: str = client.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": key},
            ExpiresIn=self.presign_expiry_sec,
        )
        return url

    def cleanup(self) -> None:
        if not self.auto_cleanup or not self._uploaded_keys:
            return
        client = self._get_client()
        for key in list(self._uploaded_keys):
            with suppress(Exception):
                # 1일 Lifecycle 안전망이 최종 정리
                client.delete_object(Bucket=self.bucket, Key=key)
        self._uploaded_keys.clear()

    def __enter__(self) -> S3CompatibleMediaHost:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.cleanup()
