"""Регистрация коннекторов Bitrix24 и создание открытой линии для портала.

Запуск из /mono/crm: python scripts/setup_bitrix.py <domain>
"""
import asyncio
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from app.repositories.crm_repo import CrmAccountRepository  # noqa: E402
from app.services.providers.bitrix.client import BitrixClient  # noqa: E402
from core.config import settings  # noqa: E402
from core.database import get_session  # noqa: E402
from infra.crypto import decrypt  # noqa: E402

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

_LOC = "crm/scripts/setup_bitrix.py"


async def main(domain: str):
    async with get_session() as session:
        repo = CrmAccountRepository(session)
        rows = await repo.get_multi(filters={"domain": domain}, limit=1)
        if not rows:
            log.error("%s.main: connection not found domain=%s", _LOC, domain)
            return
        conn = rows[0]
        access_token = decrypt(conn.access_token_enc)
        bx = BitrixClient(domain=domain, access_token=access_token)
        for connector_id, connector_name in zip(
            settings.BITRIX_CONNECTOR_MAP.values(),
            settings.BITRIX_CONNECTOR_NAMES.values(),
        ):
            try:
                await bx.register_connector(connector_id, name=connector_name)
                log.info("registered: %s", connector_id)
            except Exception as e:
                log.error(
                    "\n\n !!! --- ERROR --- !!! %s.main register_connector "
                    "connector_id=%s e=%s\n\n",
                    _LOC, connector_id, e,
                )
        try:
            line_id = await bx.create_open_line("DoveChat")
            log.info("open line created: %s", line_id)
        except Exception as e:
            log.error(
                "\n\n !!! --- ERROR --- !!! %s.main create_open_line e=%s\n\n",
                _LOC, e,
            )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: python scripts/setup_bitrix.py <domain>")
    asyncio.run(main(sys.argv[1]))