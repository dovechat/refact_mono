"""Trial Expire DAG: daily cleanup of trial users older than 2 days."""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

import httpx
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from sqlalchemy import select

from core.config import settings
from core.database import get_session
from models.lines import LineStatus
from models.notifications import NotificationSettings  # noqa: F401
from models.tenants import Tenant, User, UserStatus  # noqa: F401
from notification.notification_repo import (
    NotificationLogRepository,
    NotificationSettingsRepository,
)
from notification.notification_service import NotificationService
from repo.conversation_repo import ConversationRepository
from repo.instance_repo import InstanceRepository
from repo.line_repo import ChannelAccountRepository, LineRepository
from repo.membership_repo import MembershipRepository
from repo.message_repo import MessageRepository
from repo.user import UserRepository
from services.cleanup_service import CleanupService

log = logging.getLogger("airflow.task")

TG_CONNECTOR_URL = "http://tg-connector:8000"
TRIAL_DAYS = 2
ERR = "\n\n !!! --- ERROR --- !!! airflow/dags/trial_expire_dag.py"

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


async def _expire_trial_users(now: datetime) -> None:
    cutoff = (
        (now - timedelta(days=TRIAL_DAYS))
        .astimezone(timezone.utc)
        .replace(tzinfo=None)
    )

    async with get_session() as session:
        user_repo = UserRepository(session)
        membership_repo = MembershipRepository(session)
        line_repo = LineRepository(session)
        channel_account_repo = ChannelAccountRepository(session)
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

        result = await session.execute(
            select(User).where(
                User.status == UserStatus.trial,
                User.created_at.is_not(None),
                User.created_at < cutoff,
            )
        )
        trial_users = list(result.scalars().all())

        total_lines = 0
        total_channels = 0

        for user in trial_users:
            memberships = await membership_repo.get_multi(
                filters={
                    "user_id": user.id,
                    "role": "owner",
                    "is_active": True,
                },
                limit=1000,
            )

            for membership in memberships:
                tenant_id = membership.tenant_id
                lines = await line_repo.get_multi(
                    filters={"tenant_id": tenant_id},
                    limit=10000,
                )

                for line in lines:
                    channels = await channel_account_repo.get_multi(
                        filters={"line_id": line.id},
                        limit=100,
                    )

                    for channel in channels:
                        channel_type = channel.channel_type.value
                        try:
                            await line_repo.update(
                                line, status=LineStatus.expired
                            )
                            await cleanup_service.cleanup_line(
                                line.id,
                                channel_type=channel_type,
                            )
                            total_channels += 1
                        except Exception as e:
                            log.error(
                                f"{ERR} _expire_trial_users cleanup_line "
                                f"failed line={line.id} "
                                f"channel={channel.id} e={e}\n\n"
                            )

                        if channel_type == "telegram_user":
                            await _stop_tg_channel(line.id)

                    if channels:
                        ch = channels[0]
                        try:
                            await notification_service.notify_line_expired(
                                tenant_id=tenant_id,
                                line_name=line.name,
                                expires_at=ch.expires_at,
                                channel_type=ch.channel_type.value,
                            )
                        except Exception as e:
                            log.error(
                                f"{ERR} _expire_trial_users "
                                f"notify_line_expired failed "
                                f"line={line.id} e={e}\n\n"
                            )

                    total_lines += 1

            await user_repo.update(user, status=UserStatus.inactive)

        log.info(
            f"Trial expire {now}: users={len(trial_users)} "
            f"lines={total_lines} channels={total_channels}"
        )


def expire_trial_users_task(**context):
    execution_date = (
        context.get("logical_date") or datetime.now(timezone.utc)
    )
    asyncio.run(_expire_trial_users(execution_date))


with DAG(
    dag_id="trial_user_expire",
    description="Daily cleanup of trial users older than 2 days",
    schedule="0 1 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["trial", "dovechat"],
) as dag:
    expire = PythonOperator(
        task_id="expire_trial_users",
        python_callable=expire_trial_users_task,
    )