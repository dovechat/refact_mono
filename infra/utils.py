import httpx
import json
from core.config import settings
from infra.crypto import decrypt


async def get_file_from_s3(media_id: str) -> tuple[bytes, str]:
    from services.storage_service import StorageService
    url = StorageService().presigned_url(media_id)
    async with httpx.AsyncClient() as client:
        response = await client.get(url)
        response.raise_for_status()
        cd = response.headers.get('content-disposition', '')
        filename = 'unnamed'
        if 'filename=' in cd:
            filename = cd.split('filename=')[-1].strip('"\'')
        return response.content, filename

def decrypt_credentials(encrypted: dict) -> dict:
    """
    Decrypt credentials for internal use
    """
    if "encrypted_data" in encrypted:
        creds_js = decrypt(encrypted["encrypted_data"])
        creds = json.loads(creds_js)
        return creds
    return {}
