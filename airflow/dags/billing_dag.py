"""Billing DAG: daily charge for active channels."""
import asyncio
import logging
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from core.database import get_session
from models.notifications import NotificationSettings  # noqa: F401
from models.tenants import Tenant  # noqa: F401
from notification.notification_repo import (
    NotificationLogRepository,
    NotificationSettingsRepository,
)
from notification.notification_service import NotificationService
from repo.billing_repo import (
    BalanceLedgerRepository,
    BalanceRepository,
    TariffRepository,
)
from repo.line_repo import ChannelAccountRepository, LineRepository
from services.billing_service import BillingService

log = logging.getLogger("airflow.task")

DEFAULT_ARGS = {
    "owner": "dovechat",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


async def _charge_lines(period: datetime) -> None:
    async with get_session() as session:
        service = BillingService(
            line_repo=LineRepository(session),
            balance_repo=BalanceRepository(session),
            ledger_repo=BalanceLedgerRepository(session),
            tariff_repo=TariffRepository(session),
            channel_account_repo=ChannelAccountRepository(session),
        )
        notification_service = NotificationService(
            settings_repo=NotificationSettingsRepository(session),
            log_repo=NotificationLogRepository(session),
        )
        results = await service.charge_channels(period.date())
        for item in results["blocked_lines"]:
            await notification_service.notify_line_blocked(
                tenant_id=item["tenant_id"],
                line_name=item["line_name"],
            )
        log.info(f"Billing results for {period.date()}: {results}")


def charge_lines_task(**context) -> None:
    execution_date = (
        context.get("logical_date") or datetime.now(timezone.utc)
    )
    asyncio.run(_charge_lines(execution_date))


with DAG(
    dag_id="billing_daily_charge",
    description="Daily charge for active lines according to tariff",
    schedule="0 0 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["billing", "dovechat"],
) as dag:
    charge = PythonOperator(
        task_id="charge_active_lines",
        python_callable=charge_lines_task,
    )