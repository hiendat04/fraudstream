"""Object storage for code without a Spark session, such as the generator's uploads.

Every function takes `s3a://bucket/key` (MinIO, through boto3) or `file:///path` (tests).
"""

from __future__ import annotations

import gzip
import io
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from typing import Any, TextIO

from fraudstream.jobs.warehouse import WarehouseConfig

_S3_SCHEME = "s3a://"
_FILE_SCHEME = "file://"


def parse_s3_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith(_S3_SCHEME):
        raise ValueError(f"Expected an {_S3_SCHEME} URI, got: {uri!r}")
    without_scheme = uri[len(_S3_SCHEME):]
    bucket, _, key = without_scheme.partition("/")
    if not bucket or not key:
        raise ValueError(f"Expected {_S3_SCHEME}bucket/key, got: {uri!r}")
    return bucket, key


def join_uri(uri: str, *parts: str) -> str:
    return "/".join((uri.rstrip("/"), *parts))


def put_text(warehouse: WarehouseConfig, uri: str, text: str) -> None:
    if uri.startswith(_FILE_SCHEME):
        path = _local_path(uri)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
        return

    bucket, key = parse_s3_uri(uri)
    _client(warehouse, bucket).put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))


def get_text(warehouse: WarehouseConfig, uri: str) -> str:
    if uri.startswith(_FILE_SCHEME):
        return _local_path(uri).read_text(encoding="utf-8")

    bucket, key = parse_s3_uri(uri)
    response = _client(warehouse, bucket).get_object(Bucket=bucket, Key=key)
    return response["Body"].read().decode("utf-8")


def put_file(warehouse: WarehouseConfig, uri: str, path: Path) -> None:
    """Upload one local file, in parts when it is large, creating/overwriting the object."""

    if uri.startswith(_FILE_SCHEME):
        target = _local_path(uri)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        return

    bucket, key = parse_s3_uri(uri)
    _client(warehouse, bucket).upload_file(str(path), bucket, key)


@contextmanager
def open_text(warehouse: WarehouseConfig, uri: str) -> Iterator[TextIO]:
    """Stream one object as UTF-8 text, decompressing `.gz`, without reading it all into memory."""

    if uri.startswith(_FILE_SCHEME):
        raw = _local_path(uri).open("rb")
    else:
        bucket, key = parse_s3_uri(uri)
        raw = _client(warehouse, bucket).get_object(Bucket=bucket, Key=key)["Body"]
    try:
        binary = gzip.GzipFile(fileobj=raw) if uri.endswith(".gz") else io.BufferedReader(raw)
        yield io.TextIOWrapper(binary, encoding="utf-8", newline="")
    finally:
        raw.close()


def object_exists(warehouse: WarehouseConfig, uri: str) -> bool:
    if uri.startswith(_FILE_SCHEME):
        return _local_path(uri).exists()

    bucket, key = parse_s3_uri(uri)
    return _head_object(warehouse, bucket, key) is not None


def object_size(warehouse: WarehouseConfig, uri: str) -> int:
    """Return one object's size in bytes, or 0 if it doesn't exist."""

    if uri.startswith(_FILE_SCHEME):
        path = _local_path(uri)
        return path.stat().st_size if path.exists() else 0

    bucket, key = parse_s3_uri(uri)
    response = _head_object(warehouse, bucket, key)
    return int(response["ContentLength"]) if response is not None else 0


def object_size_or_none(warehouse: WarehouseConfig, uri: str) -> int | None:
    """None when missing, 0 when empty, in one HEAD request."""

    if uri.startswith(_FILE_SCHEME):
        path = _local_path(uri)
        return path.stat().st_size if path.exists() else None

    bucket, key = parse_s3_uri(uri)
    response = _head_object(warehouse, bucket, key)
    return int(response["ContentLength"]) if response is not None else None


def list_keys(warehouse: WarehouseConfig, uri_prefix: str, suffix: str | None = None) -> list[str]:
    """Full URIs under the prefix, sorted."""

    if uri_prefix.startswith(_FILE_SCHEME):
        root = _local_path(uri_prefix)
        if not root.exists():
            return []
        matches = [
            path for path in root.rglob("*")
            if path.is_file() and (suffix is None or path.name.endswith(suffix))
        ]
        return sorted(f"{_FILE_SCHEME}{path}" for path in matches)

    bucket, prefix = parse_s3_uri(uri_prefix)
    client = _client(warehouse, bucket)
    keys: list[str] = []
    continuation_token: str | None = None
    while True:
        list_kwargs: dict[str, Any] = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            list_kwargs["ContinuationToken"] = continuation_token
        response = client.list_objects_v2(**list_kwargs)
        for obj in response.get("Contents", []):
            if suffix is None or obj["Key"].endswith(suffix):
                keys.append(f"{_S3_SCHEME}{bucket}/{obj['Key']}")
        if not response.get("IsTruncated"):
            break
        continuation_token = response.get("NextContinuationToken")
    return sorted(keys)


def delete_prefix(warehouse: WarehouseConfig, uri_prefix: str) -> None:
    """Delete everything under a prefix, so a regenerated run doesn't mix with stale files."""

    if uri_prefix.startswith(_FILE_SCHEME):
        root = _local_path(uri_prefix)
        if root.exists():
            shutil.rmtree(root)
        return

    bucket, _ = parse_s3_uri(uri_prefix)
    client = _client(warehouse, bucket)
    keys = [parse_s3_uri(uri)[1] for uri in list_keys(warehouse, uri_prefix)]
    # S3 batch-deletes up to 1000 keys a call: one round trip for a whole run's partitions.
    for batch_start in range(0, len(keys), 1000):
        batch = keys[batch_start : batch_start + 1000]
        client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in batch]})


def delete_object(warehouse: WarehouseConfig, uri: str) -> None:
    """Delete one object. Deleting one that is already gone is not an error, as in S3."""

    if uri.startswith(_FILE_SCHEME):
        _local_path(uri).unlink(missing_ok=True)
        return

    bucket, key = parse_s3_uri(uri)
    _client(warehouse, bucket).delete_object(Bucket=bucket, Key=key)


def _local_path(uri: str) -> Path:
    return Path(uri[len(_FILE_SCHEME):])


def _head_object(warehouse: WarehouseConfig, bucket: str, key: str) -> dict[str, Any] | None:
    """Return one object's HEAD response, or None if it doesn't exist."""

    import botocore.exceptions

    try:
        return _client(warehouse, bucket).head_object(Bucket=bucket, Key=key)
    except botocore.exceptions.ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in {"404", "NoSuchKey"}:
            return None
        raise


@lru_cache(maxsize=8)
def _client(warehouse: WarehouseConfig, bucket: str) -> Any:
    """One cached client per warehouse, instead of paying boto3's setup on every call."""

    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is not installed. Run `uv sync --extra storage`, then retry this command."
        ) from exc

    endpoint, access_key, secret_key = warehouse.s3_settings(bucket)
    return boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access_key, aws_secret_access_key=secret_key)
