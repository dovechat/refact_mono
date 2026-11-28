import uuid
import json
import logging
import httpx
from minio import Minio
from repo.conversation_repo import ConversationRepository
from repo.message_repo import MessageRepository
from repo.line_repo import ChannelAccountRepository, InstanceRepository
from core.config import settings
from infra.crypto import decrypt

log = logging.getLogger("uvicorn.error")

GREEN_API_BASE = settings.proxy_green_url
ERR = "\n\n !!! --- ERROR --- !!! /mono/services/cleanup_service.py"


class CleanupService:
    def __init__(
        self,
        conversation_repo: ConversationRepository,
        message_repo: MessageRepository,
        channel_account_repo: ChannelAccountRepository,
        instance_repo: InstanceRepository,
    ):
        self.conversation_repo = conversation_repo
        self.message_repo = message_repo
        self.channel_account_repo = channel_account_repo
        self.instance_repo = instance_repo
        self.s3 = Minio(
            settings.s3_endpoint,
            access_key=settings.s3_access_key,
            secret_key=settings.s3_secret_key,
            secure=settings.s3_secure,
        )

    async def _cleanup_green_instance(
        self, line_id: uuid.UUID, channel_account
    ) -> None:
        instance = await self.instance_repo.get_instance_by_line(line_id)
        if not instance or not instance.external_id:
            log.info(f"cleanup green: no instance for line {line_id}")
            return

        token = None
        if channel_account and channel_account.credentials_encrypted:
            try:
                encrypted = channel_account.credentials_encrypted
                creds = json.loads(decrypt(encrypted["encrypted_data"]))
                token = creds["api_token"]
            except Exception as e:
                log.error(
                    f"{ERR} CleanupService._cleanup_green_instance "
                    f"decrypt credentials line_id={line_id} e={e}\n\n"
                )

        if token:
            ext_id = instance.external_id
            base = f"{GREEN_API_BASE}/waInstance{ext_id}"
            async with httpx.AsyncClient(timeout=10.0) as client:
                try:
                    await client.get(f"{base}/clearMessagesQueue/{token}")
                except Exception as e:
                    log.error(
                        f"{ERR} CleanupService._cleanup_green_instance "
                        f"clearMessagesQueue instance={ext_id} e={e}\n\n"
                    )

                try:
                    resp = await client.post(
                        f"{base}/setSettings/{token}",
                        json={"webhookUrl": ""},
                    )
                    if not str(resp.status_code).startswith("2"):
                        log.error(
                            f"{ERR} CleanupService._cleanup_green_instance "
                            f"setSettings instance={ext_id} "
                            f"status={resp.status_code} e={resp.text}\n\n"
                        )
                except httpx.TimeoutException as e:
                    log.error(
                        f"{ERR} CleanupService._cleanup_green_instance "
                        f"setSettings timeout instance={ext_id} e={e}\n\n"
                    )

                try:
                    await client.get(f"{base}/logout/{token}")
                except Exception as e:
                    log.error(
                        f"{ERR} CleanupService._cleanup_green_instance "
                        f"logout instance={ext_id} e={e}\n\n"
                    )
        else:
            log.warning(f"cleanup green: no token for line {line_id}")

        await self.instance_repo.update(
            instance,
            allocated_to_line_id=None,
            status="idle",
        )
        log.info(f"cleanup green: instance freed {instance.id}")

    async def cleanup_line(
        self, line_id: uuid.UUID, channel_type: str | None = None
    ) -> dict:
        log.info(f"cleanup_line start line_id={line_id} type={channel_type}")
        result = {
            "conversations": 0,
            "media_deleted": 0,
            "media_errors": 0,
        }

        channel_account = await self.channel_account_repo.get_by_line_and_type(
            line_id, channel_type
        )
        conversations = await self.conversation_repo.get_by_line(
            line_id, channel_type=channel_type
        )

        for conversation in conversations:
            try:
                media_ids = (
                    await self.message_repo.get_media_ids_by_conversation(
                        conversation.id
                    )
                )
                for media_id in media_ids:
                    try:
                        self.s3.remove_object(settings.s3_bucket, media_id)
                        result["media_deleted"] += 1
                    except Exception as e:
                        result["media_errors"] += 1
                        log.error(
                            f"{ERR} CleanupService.cleanup_line "
                            f"s3 remove media_id={media_id} e={e}\n\n"
                        )

                try:
                    await self.conversation_repo.delete(conversation)
                except Exception as e:
                    log.error(
                        f"{ERR} CleanupService.cleanup_line "
                        f"conversation delete id={conversation.id} e={e}\n\n"
                    )
                result["conversations"] += 1
            except Exception as e:
                log.error(
                    f"{ERR} CleanupService.cleanup_line "
                    f"conversation id={conversation.id} e={e}\n\n",
                    exc_info=True,
                )

        if channel_type == "whatsapp_green":
            await self._cleanup_green_instance(line_id, channel_account)

        await self.channel_account_repo.update(
            channel_account,
            session_string=None,
            credentials_encrypted={},
            bot_token=None,
            connection_status="disconnected",
        )

        log.info(f"cleanup_line finished line_id={line_id} result={result}")
        return result