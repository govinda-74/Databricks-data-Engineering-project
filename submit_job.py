"""Start a one-time Databricks job from one of the *_job.json files.

    python submit_job.py src/sql/gold_job.json

The files say <you> where your Databricks user name belongs. This script asks the
Databricks CLI who is signed in and fills that in, so no email address is in the repo.
"""

import argparse
import json
import subprocess
import sys
from pathlib import Path

parser = argparse.ArgumentParser(description="Start a one-time Databricks job")
parser.add_argument("job_file", type=Path)
parser.add_argument("--profile", default="free-edition")
parser.add_argument("--dry-run", action="store_true", help="only show the job, do not start it")
args = parser.parse_args()

me = subprocess.run(
    ["databricks", "current-user", "me", "--profile", args.profile, "--output", "json"],
    check=False, capture_output=True, text=True, encoding="utf-8",
)
if me.returncode != 0:
    sys.exit(me.stderr)
user = json.loads(me.stdout)["userName"]
job = json.dumps(json.loads(args.job_file.read_text(encoding="utf-8").replace("<you>", user)))

if args.dry_run:
    print(job)
else:
    # Waits until the job is finished. A failed job gives a failed exit code.
    command = ["databricks", "jobs", "submit", "--json", job, "--profile", args.profile]
    sys.exit(subprocess.run(command, check=False).returncode)
