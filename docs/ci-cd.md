# Automatic tests and deployment

GitHub checks every change and sends it to Databricks (`.github/workflows/ci.yml`).

```mermaid
flowchart LR
    PR[Pull request] --> L[lint: ruff] & T[test: pytest]
    M[Change on main] --> L2[lint] & T2[test] --> P[check the plan] --> D[deploy to prod]
```

| Step | What it does |
|---|---|
| `lint` | ruff looks for mistakes and untidy code |
| `test` | Runs all tests with a small Spark on GitHub's computer. Databricks is not needed |
| `deploy` | Only on `main`, and only when both checks passed: validates the bundle, checks the plan, deploys |

## Keeping the daily job safe

- **No second copy.** The deployment signs in as the same user as on the PC, so it finds the existing job and updates it.
- **Plan check.** `ci/check_plan.py` stops the deployment if it would create, replace or delete anything.
  To add a new resource on purpose, run `databricks bundle deploy -t prod --profile free-edition` on the PC once.
- **The pipeline cannot be deleted** by a deployment (`prevent_destroy`), because its tables would go with it.

## The token

GitHub signs in with a Databricks token, saved as the GitHub secret `DATABRICKS_TOKEN`. It is never in the repo,
pull requests cannot use it, and the workflow hides the owner's email address in its public log.
A service principal (a separate robot user) is the better choice in a company. Here it would get its own folder and so
its own second copy of the job, so this project uses a token with limited rights instead.

The token needs the scopes `jobs`, `pipelines`, `workspace` and `alerts`. `alerts` is for the late-data warning.

When the token expires, only `deploy` fails; the daily job keeps running. Make a new one and replace the secret.

## Run the checks on the PC

Needs Java 17 or 21 (23 also worked here, 26 is too new) and Python 3.12:

```
pip install ".[test]" ruff==0.17.8
ruff check .
pytest
```
