"""Stop a deployment that would create, replace or delete something in Databricks.

    databricks bundle plan -t prod -o json > plan.json
    python check_plan.py plan.json

An automatic deployment may only update what is already there. A new resource (for example a
second copy of the daily job) or a deletion needs a person, who runs the deployment by hand.
Only names and actions are printed: the full plan holds the owner's email address.
"""

import json
import sys
from pathlib import Path

ALLOWED = {"skip", "update"}


def blocked_changes(plan: dict) -> dict[str, str]:
    """The planned changes that are not allowed, as {resource: action}."""
    return {name: step["action"] for name, step in plan["plan"].items() if step["action"] not in ALLOWED}


if __name__ == "__main__":
    plan = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    if not plan.get("plan"):
        sys.exit("The plan is empty, so something is wrong with it. Nothing was deployed.")
    for name, step in plan["plan"].items():
        print(f"{step['action']:10} {name}")
    if blocked := blocked_changes(plan):
        sys.exit(f"Stopped, nothing was deployed. Needs a person: {blocked}")
