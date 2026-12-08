"""Accept one reading: wrap it in a job descriptor and put it on the bronze stream.

No FastAPI in here: plain arguments in, a job id out, and errors from
app.exceptions. The endpoint in app/api/ingest.py turns those into status codes.
"""

import hashlib
import logging
from datetime import UTC, datetime
from functools import lru_cache
from uuid import uuid4

from ulid import ULID
from valkey import ValkeyError
from valkey.asyncio import Valkey

from app.config import get_settings
from app.exceptions import InvalidRequest, QueueUnavailable
from app.models import InlinePayload, JobDescriptor, Payload, ReferencePayload
from app.queue import STREAM_BRONZE, enqueue
from app.storage import S3Storage

logger = logging.getLogger(__name__)


@lru_cache
def _storage() -> S3Storage:
    return S3Storage()


def landing_key(job_id: str, received_at: datetime) -> str:
    return f"{received_at:%Y/%m/%d}/{job_id}.json"


def build_payload(body: bytes, job_id: str, received_at: datetime) -> Payload:
    """Inline when small enough, otherwise upload to landing and reference it."""
    settings = get_settings()
    size_bytes = len(body)
    digest = hashlib.sha256(body).hexdigest()

    try:
        data = body.decode()
    except UnicodeDecodeError:
        raise InvalidRequest("body must be utf-8") from None

    if size_bytes <= settings.INLINE_PAYLOAD_MAX_BYTES:
        return InlinePayload(
            mode="inline", data=data, size_bytes=size_bytes, sha256=digest
        )

    key = landing_key(job_id, received_at)
    _storage().upload_file(settings.S3_BUCKET_LANDING, key, body)
    return ReferencePayload(
        mode="reference", s3_key=key, size_bytes=size_bytes, sha256=digest
    )


async def accept_reading(
    valkey: Valkey,
    body: bytes,
    tenant_id: str,
    device_id: str,
    pipeline_hint: str | None = None,
) -> str:
    if not body:
        raise InvalidRequest("empty body")

    job_id = str(ULID())
    received_at = datetime.now(UTC)

    descriptor = JobDescriptor(
        job_id=job_id,
        trace_id=uuid4().hex,
        stage="bronze",
        tenant_id=tenant_id,
        device_id=device_id,
        is_file=False,
        pipeline_hint=pipeline_hint,
        received_at=received_at,
        payload=build_payload(body, job_id, received_at),
    )

    try:
        await enqueue(valkey, STREAM_BRONZE, descriptor)
    except ValkeyError:
        raise QueueUnavailable("queue unavailable") from None

    logger.info("accepted job_id=%s device=%s bytes=%d", job_id, device_id, len(body))
    return job_id
