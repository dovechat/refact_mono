"""Low balance DAG: daily notification about low tenant balance."""

import asyncio
import logging
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator

from airflow import DAG
from core.config import settings
from dag_di import transaction
from models.lines import Line  # noqa: F401
from models.notifications import NotificationSettings  # noqa: F401
from models.tenants import Tenant  # noqa: F401
from notification.notification_service import NotificationService
from services.billing_service import BillingService

log = logging.getLogger("airflow.task")


async def _check_low_balance() -> None:
    warn_days = list(settings.low_balance_warn_days)

    async with transaction() as rc:
        billing_service = await rc.get(BillingService)
        notification_service = await rc.get(NotificationService)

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
