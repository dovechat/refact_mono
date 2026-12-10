import pytest
import pytest_asyncio
from httpx import AsyncClient

from app.api.main import app


@pytest_asyncio.fixture
async def client():
    async with app.router.lifespan_context(app):
        async with AsyncClient(app=app, base_url="http://test") as ac:
            yield ac


@pytest.fixture
def token_with_tenant():
    """Mock token header for tests"""
    return {"Authorization": "Bearer mock-token"}
