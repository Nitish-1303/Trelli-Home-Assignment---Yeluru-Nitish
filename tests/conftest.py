import asyncio

import pytest


@pytest.fixture(autouse=True)
def disable_flakiness(monkeypatch):
    async def stable_flaky_call() -> None:
        await asyncio.sleep(0)

    monkeypatch.setattr("app.business.functions.flaky_call", stable_flaky_call)
