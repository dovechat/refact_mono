"""Expire DAG: daily check of channel_accounts past expires_at."""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

import httpx
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from core.config import settings
from core.database import get_session
from models.notifications import NotificationSettings  # noqa: F401
from models.tenants import Tenant  # noqa: F401
from notification.notification_repo import (
    NotificationLogRepository,
    NotificationSettingsRepository,
)
from notification.notification_service import NotificationService
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.message_repo import MessageRepository
from services.cleanup_service import CleanupService
from services.line_service import LineService

log = logging.getLogger("airflow.task")

TG_CONNECTOR_URL = "http://tg-connector:8000"
ERR = "\n\n !!! --- ERROR --- !!! airflow/dags/expire_dag.py"

DEFAULT_ARGS = {
    "owner": "dovechat",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
}


async def _stop_tg_channel(line_id) -> None:
    try:
        async with httpx.AsyncClient() as client:
            await client.post(
                f"{TG_CONNECTOR_URL}/channels/{line_id}/stop",
                headers={"X-Internal-Token": settings.internal_api_token},
            )
    except Exception as e:
        log.error(
            f"{ERR} _stop_tg_channel stop failed line={line_id} e={e}\n\n"
        )


async def _expire_channels(now: datetime) -> None:
    async with get_session() as session:
        channel_account_repo = ChannelAccountRepository(session)
        service = LineService(
            line_repo=LineRepository(session),
            channel_account_repo=channel_account_repo,
        )
        notification_service = NotificationService(
            settings_repo=NotificationSettingsRepository(session),
            log_repo=NotificationLogRepository(session),
        )
        cleanup_service = CleanupService(
            conversation_repo=ConversationRepository(session),
            message_repo=MessageRepository(session),
            channel_account_repo=channel_account_repo,
            instance_repo=InstanceRepository(session),
        )

        results = await service.expire_channels(now)

        for item in results["expired_channels"]:
            channel = item["channel"]
            line = item["line"]
            channel_type = channel.channel_type.value

            await notification_service.notify_line_expired(
                tenant_id=line.tenant_id,
                line_name=line.name,
                expires_at=channel.expires_at,
                channel_type=channel_type,
            )

            if channel_type == "telegram_user":
                await _stop_tg_channel(line.id)

            if item["line_expired"]:
                for ch in item["all_channels"]:
                    await cleanup_service.cleanup_line(
                        line.id,
                        channel_type=ch.channel_type.value,
                    )

        log.info(f"Expire results at {now}: {results}")


def expire_channels_task(**context):
    execution_date = (
        context.get("logical_date") or datetime.now(timezone.utc)
    )
    asyncio.run(_expire_channels(execution_date))


with DAG(
    dag_id="channel_expire_check",
    description="Daily expiration of channel_accounts past expires_at",
    schedule="0 0 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["lines", "dovechat"],
) as dag:
    expire = PythonOperator(
        task_id="expire_channels",
        python_callable=expire_channels_task,
    )