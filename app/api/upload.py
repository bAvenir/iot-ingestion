"""POST /upload: one file in, a job id out."""

from fastapi import APIRouter, File, Header, HTTPException, Request, UploadFile, status

from app.exceptions import InvalidRequest, QueueUnavailable, StorageUnavailable
from app.services.upload import upload_file_service

upload_router = APIRouter(tags=["upload"])

MAX_REQUEST_BYTES = 15 * 1024 * 1024


@upload_router.post("/upload", status_code=status.HTTP_202_ACCEPTED)
async def upload_file(
    request: Request,
    file: UploadFile = File(),
    device_id: str = Header(alias="X-Device-Id"),
    tenant_id: str = Header(alias="X-Tenant-Id"),
) -> dict[str, str]:
    if file.size is not None and file.size > MAX_REQUEST_BYTES:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, "file too large")

    body = await file.read()
    try:
        job_id = await upload_file_service(
            request.app.state.valkey,
            body,
            file.filename,
            file.content_type,
            tenant_id,
            device_id,
        )
    except InvalidRequest as e:
        raise HTTPException(status_code=400, detail=str(e)) from None
    except (QueueUnavailable, StorageUnavailable) as e:
        raise HTTPException(status_code=503, detail=str(e)) from None

    return {"job_id": job_id}
