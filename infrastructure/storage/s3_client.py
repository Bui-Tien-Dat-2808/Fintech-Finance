"""Shared S3-compatible Object Storage client (Cloudflare R2 / RustFS / S3)."""

from __future__ import annotations

import io
import json
import os
from typing import Any

from shared.logging.logger import get_logger


class CloudS3Client:
    """Thin boto3 wrapper supporting Cloudflare R2 and local S3-compatible stores."""

    def __init__(
        self,
        endpoint_url: str | None = None,
        access_key_id: str | None = None,
        secret_access_key: str | None = None,
        region_name: str | None = None,
        bucket_bronze: str | None = None,
        bucket_silver: str | None = None,
        auto_create_bucket: bool | None = None,
        strict: bool | None = None,
    ) -> None:
        self._logger = get_logger(self.__class__.__name__)
        self.endpoint_url = (
            endpoint_url
            if endpoint_url is not None
            else (os.getenv("S3_ENDPOINT_URL") or os.getenv("S3_ENDPOINT") or "").strip()
        )
        self.access_key_id = (
            access_key_id
            if access_key_id is not None
            else (os.getenv("S3_ACCESS_KEY_ID") or os.getenv("S3_ACCESS_KEY") or "").strip()
        )
        self.secret_access_key = (
            secret_access_key
            if secret_access_key is not None
            else (os.getenv("S3_SECRET_ACCESS_KEY") or os.getenv("S3_SECRET_KEY") or "").strip()
        )
        self.region_name = (
            region_name
            if region_name is not None
            else (os.getenv("S3_REGION") or "auto").strip()
        )
        self.bucket_bronze = (
            bucket_bronze
            if bucket_bronze is not None
            else (os.getenv("S3_BUCKET_BRONZE") or "finnhub-bronze").strip()
        )
        self.bucket_silver = (
            bucket_silver
            if bucket_silver is not None
            else (os.getenv("S3_BUCKET_SILVER") or "finnhub-silver").strip()
        )
        self.auto_create_bucket = (
            auto_create_bucket
            if auto_create_bucket is not None
            else os.getenv("S3_AUTO_CREATE_BUCKET", "false").strip().lower() == "true"
        )
        self.strict = (
            strict
            if strict is not None
            else os.getenv("STRICT_OBJECT_STORAGE", "false").strip().lower() == "true"
        )
        self._client: Any = None

    def is_configured(self) -> bool:
        return bool(self.endpoint_url and self.access_key_id and self.secret_access_key)

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client

        import boto3
        from botocore.config import Config

        self._client = boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key_id,
            aws_secret_access_key=self.secret_access_key,
            region_name=self.region_name,
            config=Config(
                signature_version="s3v4",
                retries={"max_attempts": 3, "mode": "standard"},
            ),
        )
        return self._client

    def _ensure_bucket(self, bucket: str) -> None:
        if not self.auto_create_bucket:
            return
        client = self._get_client()
        try:
            client.head_bucket(Bucket=bucket)
        except Exception:
            client.create_bucket(Bucket=bucket)

    def put_json(self, bucket: str, key: str, payload: Any) -> bool:
        if not self.is_configured():
            if self.strict:
                raise RuntimeError("Object storage is enabled in strict mode but S3 credentials are missing.")
            self._logger.info("Skipping S3 JSON upload (S3 not configured): %s/%s", bucket, key)
            return False

        client = self._get_client()
        self._ensure_bucket(bucket)
        body = json.dumps(payload, default=str).encode("utf-8")
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )
        self._logger.info("Uploaded JSON to s3://%s/%s (%d bytes)", bucket, key, len(body))
        return True

    def put_parquet(self, bucket: str, key: str, df: Any) -> bool:
        if not self.is_configured():
            if self.strict:
                raise RuntimeError("Object storage is enabled in strict mode but S3 credentials are missing.")
            self._logger.info("Skipping S3 Parquet upload (S3 not configured): %s/%s", bucket, key)
            return False

        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, compression="snappy")
        body = buffer.getvalue()

        client = self._get_client()
        self._ensure_bucket(bucket)
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType="application/octet-stream",
        )
        self._logger.info("Uploaded Parquet to s3://%s/%s (%d bytes)", bucket, key, len(body))
        return True
