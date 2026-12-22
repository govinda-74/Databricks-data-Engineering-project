"""Tests for the check that keeps an automatic deployment from creating or deleting things."""

import pytest
from check_plan import blocked_changes


@pytest.mark.parametrize("action", ["skip", "update"])
def test_harmless_actions_pass(action):
    assert blocked_changes({"plan": {"resources.jobs.energy_daily": {"action": action}}}) == {}


@pytest.mark.parametrize("action", ["create", "delete", "recreate", "something_new"])
def test_other_actions_are_blocked(action):
    plan = {"plan": {"resources.jobs.a": {"action": "skip"}, "resources.jobs.b": {"action": action}}}
    assert blocked_changes(plan) == {"resources.jobs.b": action}
