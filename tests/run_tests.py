# Databricks notebook source
# MAGIC %md
# MAGIC # Run the pytest tests on Databricks
# MAGIC
# MAGIC Installs pytest (only for this notebook session; it is gone when the session ends),
# MAGIC then runs every test in the `tests` folder next to this notebook.
# MAGIC The run fails if any test fails, so a red job run means "look at the output below".

# COMMAND ----------

# MAGIC %pip install pytest --quiet

# COMMAND ----------

import contextlib
import io
import os
import sys

import pytest

# This notebook sits in <project>/tests/, so the project folder is one level up.
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
if not notebook_path.startswith("/Workspace"):
    notebook_path = "/Workspace" + notebook_path
project_dir = os.path.dirname(os.path.dirname(notebook_path))
os.chdir(project_dir)  # pytest reads pyproject.toml from here
sys.dont_write_bytecode = True



class Results:
    """Tiny pytest plugin that remembers each test's outcome, so we can show a summary."""

    def __init__(self):
        self.rows = []

    def pytest_runtest_logreport(self, report):
        if report.when == "call" or report.outcome != "passed":
            self.rows.append((report.nodeid.split("::")[-1], report.outcome, report.longreprtext))

    def pytest_collectreport(self, report):
        # A test file that cannot even be loaded (for example an import error).
        if report.failed:
            self.rows.append((report.nodeid or "collection", "error", report.longreprtext))


results = Results()
errors = io.StringIO()  # pytest prints setup problems (exit code 4) here
with contextlib.redirect_stderr(errors):
    exit_code = pytest.main(["tests", "-v", "-p", "no:cacheprovider", "--color=no", "--import-mode=importlib"], plugins=[results])

passed = sum(1 for _, outcome, _ in results.rows if outcome == "passed")
for name, outcome, detail in results.rows:
    print(f"{outcome.upper():7} {name}")
    if outcome != "passed":
        print(detail)

summary = f"{passed} of {len(results.rows)} tests passed (pytest exit code {exit_code})"
print(summary)
if exit_code != 0:
    raise AssertionError(summary + "\n" + errors.getvalue()[-1500:] + "\n" + "\n".join(f"{n}: {d[-1500:]}" for n, o, d in results.rows if o != "passed"))
dbutils.notebook.exit(summary)
