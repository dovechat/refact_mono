import logging
import uuid

from fastapi import APIRouter, Depends, Query, status
from fastapi.security import HTTPBearer

from dishka.integrations.fastapi import FromDishka, inject

from app.core.dependencies import (
    check_tenant_access,
    require_system_admin,
)
from app.core.uow import account_transaction
from app.schemas.billing_schemas import (
    BalanceAdjust,
    BalanceLedgerResponse,
    BalanceResponse,
    BillingHistoryItem,
    PaymentCreate,
    PaymentResponse,
    PaymentStatusUpdate,
    TariffCreate,
    TariffResponse,
    TariffUpdate,
)
from app.services.billing_service import BillingService
from core.dependencies import get_current_user
from schemas.auth_schemas import UserContext

log = logging.getLogger("uvicorn.error")
auth_scheme = HTTPBearer()

billing_router = APIRouter(
    tags=["Billing"],
    prefix="/tenants/{tenant_id}/billing",
    dependencies=[Depends(auth_scheme), Depends(account_transaction)],
)

tariff_router = APIRouter(
    tags=["Tariffs"],
    prefix="/tariffs",
    dependencies=[Depends(auth_scheme), Depends(account_transaction)],
)


# === BALANCE ENDPOINTS ===


@billing_router.get("/balance", response_model=BalanceResponse)
@inject
async def get_balance(
    billing_service: FromDishka[BillingService],
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> BalanceResponse:
    log.error(f"get_balance called tenant_id={tenant_id} user={current_user.tenant_id}")
    try:
        result = await billing_service.get_balance(tenant_id)
        log.error(f"get_balance result={result}")
        return result
    except Exception as e:
        log.error(f"get_balance error: {e}", exc_info=True)
        raise


@billing_router.post("/balance/adjust", response_model=BalanceResponse)
@inject
async def adjust_balance(
    billing_service: FromDishka[BillingService],
    data: BalanceAdjust,
    current_user: UserContext = Depends(require_system_admin),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> BalanceResponse:
    """Manual balance adjustment (admin only)"""
    return await billing_service.adjust_balance(tenant_id, data)


@billing_router.get("/balance/history", response_model=list[BalanceLedgerResponse])
@inject
async def get_ledger_history(
    billing_service: FromDishka[BillingService],
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> list[BalanceLedgerResponse]:
    """Get balance ledger history"""
    return await billing_service.get_ledger_history(tenant_id, skip, limit)


# === PAYMENT ENDPOINTS ===
@billing_router.post(
    "/payments", response_model=PaymentResponse, status_code=status.HTTP_201_CREATED
)
@inject
async def create_payment(
    billing_service: FromDishka[BillingService],
    data: PaymentCreate,
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> PaymentResponse:
    """Create payment request"""
    return await billing_service.create_payment(tenant_id, data)


@billing_router.get("/payments", response_model=list[BillingHistoryItem])
@inject
async def get_payments(
    billing_service: FromDishka[BillingService],
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=500),
    current_user: UserContext = Depends(get_current_user),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> list[BillingHistoryItem]:
    """Get payment history"""
    return await billing_service.get_payments(tenant_id, skip, limit)


@billing_router.patch("/payments/{payment_id}", response_model=PaymentResponse)
@inject
async def update_payment_status(
    billing_service: FromDishka[BillingService],
    payment_id: uuid.UUID,
    data: PaymentStatusUpdate,
    current_user: UserContext = Depends(require_system_admin),
    tenant_id: uuid.UUID = Depends(check_tenant_access),
) -> PaymentResponse:
    """Update payment status manually (admin only)"""
    return await billing_service.update_payment_status(payment_id, tenant_id, data)


# === TARIFF ENDPOINTS ===


@tariff_router.get("/", response_model=list[TariffResponse])
@inject
async def get_tariffs(
    billing_service: FromDishka[BillingService],
    current_user: UserContext = Depends(get_current_user),
) -> list[TariffResponse]:
    """Get all active tariffs"""
    return await billing_service.get_tariffs()


@tariff_router.post("/", response_model=TariffResponse, status_code=status.HTTP_201_CREATED)
@inject
async def create_tariff(
    billing_service: FromDishka[BillingService],
    data: TariffCreate,
    current_user: UserContext = Depends(require_system_admin),
) -> TariffResponse:
    """Create new tariff (admin only)"""
    return await billing_service.create_tariff(data)


@tariff_router.patch("/{tariff_id}", response_model=TariffResponse)
@inject
async def update_tariff(
    billing_service: FromDishka[BillingService],
    tariff_id: uuid.UUID,
    data: TariffUpdate,
    current_user: UserContext = Depends(require_system_admin),
) -> TariffResponse:
    """Update tariff (admin only)"""
    return await billing_service.update_tariff(tariff_id, data)
