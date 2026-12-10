"""Low balance DAG: daily notification about low tenant balance."""

import asyncio
import logging
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator

from airflow import DAG
from core.config import settings
from core.database import get_session
from models.lines import Line  # noqa: F401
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
from repo.line_repo import LineRepository
from services.billing_service import BillingService

log = logging.getLogger("airflow.task")


async def _check_low_balance() -> None:
    warn_days = list(settings.low_balance_warn_days)

    async with get_session() as session:
        billing_service = BillingService(
            line_repo=LineRepository(session),
            balance_repo=BalanceRepository(session),
            ledger_repo=BalanceLedgerRepository(session),
            tariff_repo=TariffRepository(session),
        )
        notification_service = NotificationService(
            settings_repo=NotificationSettingsRepository(session),
            log_repo=NotificationLogRepository(session),
        )

        targets = await billing_service.get_low_balance_tenants(warn_days)

        for t in targets:
            await notification_service.notify_low_balance(
                tenant_id=t["tenant_id"],
                balance=t["balance"],
                days_left=t["days_left"],
            )

        log.info(f"Low balance check: notified={len(targets)}")


def check_low_balance(**context):
    asyncio.run(_check_low_balance())


with DAG(
    dag_id="low_balance_check",
    schedule="0 0 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["billing", "notifications"],
) as dag:
    PythonOperator(
        task_id="check_low_balance",
        python_callable=check_low_balance,
    )
