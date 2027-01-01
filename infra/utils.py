import asyncio
import json

from infra.crypto import decrypt


def _read_object(media_id: str) -> tuple[bytes, str]:
    from core.config import settings
    from services.storage_service import StorageService

    response = StorageService().client.get_object(settings.s3_bucket, str(media_id))
    try:
        filename = response.headers.get("x-amz-meta-filename") or "unnamed"
        return response.read(), filename
    finally:
        response.close()
        response.release_conn()


async def get_file_from_s3(media_id: str) -> tuple[bytes, str]:
    return await asyncio.to_thread(_read_object, media_id)


def decrypt_credentials(encrypted: dict) -> dict:
    """
    Decrypt credentials for internal use
    """
    if "encrypted_data" in encrypted:
        creds_js = decrypt(encrypted["encrypted_data"])
        creds = json.loads(creds_js)
        return creds
    return {}