"""Accept one file: store it in the documents bucket and put a job on the bronze stream.

No FastAPI in here: plain arguments in, a job id out, and errors from
app.exceptions. The endpoint in app/api/upload.py turns those into status codes.
"""

import asyncio
import hashlib
import logging
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from ulid import ULID
from valkey import ValkeyError
from valkey.asyncio import Valkey

from app.config import get_settings
from app.exceptions import InvalidRequest, QueueUnavailable, StorageUnavailable
from app.models import JobDescriptor, ReferencePayload
from app.queue import STREAM_BRONZE, enqueue
from app.storage import S3Storage

logger = logging.getLogger(__name__)


@lru_cache
def _storage() -> S3Storage:
    return S3Storage()


async def upload_file_service(
    valkey: Valkey,
    body: bytes,
    filename: str | None,
    content_type: str | None,
    tenant_id: str,
    device_id: str,
) -> str:
    if not body:
        raise InvalidRequest("empty file")

    job_id = str(ULID())
    received_at = datetime.now(UTC)

    file_suffix = Path(filename or "").suffix.lower()

    key = f"{device_id}/{job_id}{file_suffix}"

    try:
        await asyncio.to_thread(
            _storage().upload_file, get_settings().S3_BUCKET_DOCUMENTS, key, body
        )
    except ClientError, BotoCoreError:
        logger.exception("file upload failed: %s", key)
        raise StorageUnavailable("storage unavailable") from None

    descriptor = JobDescriptor(
        job_id=job_id,
        trace_id=uuid4().hex,
        stage="bronze",
        tenant_id=tenant_id,
        device_id=device_id,
        received_at=received_at,
        filename=filename,
        is_file=True,
        content_type=content_type,
        payload=ReferencePayload(
            mode="reference",
            s3_key=key,
            size_bytes=len(body),
            sha256=hashlib.sha256(body).hexdigest(),
        ),
    )

    try:
        await enqueue(valkey, STREAM_BRONZE, descriptor)
    except ValkeyError:
        raise QueueUnavailable("queue unavailable") from None

    logger.info(
        "accepted file job_id=%s device=%s bytes=%d", job_id, device_id, len(body)
    )
    return job_id
