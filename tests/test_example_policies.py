from pathlib import Path

import pytest

from revertx.core.policy import load_policy

POLICIES = sorted((Path(__file__).resolve().parents[1] / "examples" / "policies").glob("*.yaml"))
if not POLICIES:
    raise RuntimeError("No example policies found in examples/policies")


@pytest.mark.parametrize("path", POLICIES, ids=lambda path: path.name)
def test_example_policy_loads_and_fails_closed(path: Path) -> None:
    assert load_policy(path).fail_closed is True
