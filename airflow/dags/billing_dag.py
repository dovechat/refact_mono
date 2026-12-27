"""Billing DAG: daily charge for active channels."""

import asyncio
import logging
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator

from airflow import DAG
from dag_di import transaction
from models.notifications import NotificationSettings  # noqa: F401
from models.tenants import Tenant  # noqa: F401
from notification.notification_service import NotificationService
from services.billing_service import BillingService

log = logging.getLogger("airflow.task")

DEFAULT_ARGS = {
    "owner": "dchat",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


async def _charge_lines(period: datetime) -> None:
    async with transaction() as rc:
        service = await rc.get(BillingService)
        notification_service = await rc.get(NotificationService)
        results = await service.charge_channels(period.date())
        for item in results["blocked_lines"]:
            await notification_service.notify_line_blocked(
                tenant_id=item["tenant_id"],
                line_name=item["line_name"],
            )
        log.info(f"Billing results for {period.date()}: {results}")


def charge_lines_task(**context) -> None:
    execution_date = context.get("logical_date") or datetime.now(timezone.utc)
    asyncio.run(_charge_lines(execution_date))


with DAG(
    dag_id="billing_daily_charge",
    description="Daily charge for active lines according to tariff",
    schedule="0 0 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["billing", "dchat"],
) as dag:
    charge = PythonOperator(
        task_id="charge_active_lines",
        python_callable=charge_lines_task,
    )
