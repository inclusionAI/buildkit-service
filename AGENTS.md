# Working in BuildKit Service

1. Check `git status --short --branch` and preserve unrelated work. Start with the [README](README.md) and locate the affected component in the [development guide](docs/development.md).
2. Trace the caller and tests before editing. For HTTP changes, check both standalone and durable paths against the [API contract](docs/buildctl-daemon.md) and [compatibility suite](docs/v1-compat-regression.md). For schema changes, append and register a migration, then test upgrades and repeated application.
3. Write Go comments in English. Explain invariants and failure boundaries. Keep task history in Git. Never commit credentials, local paths or generated reports.
4. Keep the README focused on a first build. Link new guides from the [docs index](docs/README.md). Update English and existing Chinese counterparts together. Keep credentials, site-specific runbooks and production values outside the repository. Use synthetic data for offline chart checks.
5. Run the [relevant checks](docs/development.md#verification) from the repository root. Stage intended new Go files before `make fmt-check`. Review the staged diff and report skipped checks. Confirm the target before running tests that publish, delete or deploy.
