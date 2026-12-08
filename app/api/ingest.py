"""M1 — POST /ingest: one raw reading in, a job id out."""

from fastapi import APIRouter, Header, HTTPException, Request, status

from app.exceptions import InvalidRequest, QueueUnavailable
from app.services.ingest import accept_reading

ingest_router = APIRouter(tags=["ingest"])

MAX_REQUEST_BYTES = 1024 * 1024


@ingest_router.post(
    "/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    # The body is read raw via request.body(), which FastAPI cannot see from the
    # signature — so declare it here or /docs renders no editor box.
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": {"type": "object"}}},
        }
    },
)
async def ingest_reading(
    request: Request,
    device_id: str = Header(alias="X-Device-Id"),
    tenant_id: str = Header(alias="X-Tenant-Id"),
    pipeline_hint: str | None = Header(default=None, alias="X-Pipeline-Hint"),
) -> dict[str, str]:
    if int(request.headers.get("content-length", 0)) > MAX_REQUEST_BYTES:
        raise HTTPException(
            status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, "request too large"
        )

    body = await request.body()

    try:
        job_id = await accept_reading(
            request.app.state.valkey, body, tenant_id, device_id, pipeline_hint
        )
    except InvalidRequest as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    except QueueUnavailable as e:
        raise HTTPException(status_code=503, detail=str(e)) from None

    return {"job_id": job_id}
