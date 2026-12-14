"""Run byte-enabled Guards through the real Linux coordinator and worker pools."""
import pytest
from test_shared_guard_service import exercise_real_guards, pytestmark, service


@pytest.mark.asyncio
async def test_real_guards_charge_independent_byte_budgets_through_settlement(service):
    await exercise_real_guards(service, memory=True)
