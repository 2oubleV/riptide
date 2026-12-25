# Riptide

Real time streaming pipeline over public crypto trades: Redpanda, Flink SQL, ClickHouse, FastAPI gateway. Portfolio project for data engineer recruiters. The approved design is `docs/SPEC.md`; decisions and measured numbers go in `docs/DECISIONS.md`.

Riptide only reads public market data. It never places orders and never uses an API key or account.

## Rules

- No em dash character (U+2014) anywhere: code, comments, docs, UI. Use a colon, comma, parentheses, or rephrase.
- Code, comments and docs in English. The README starts with a short French summary.
- Python through `uv` only (Python 3.12 pinned). Lint with `ruff`, test with `pytest`.
- Everything runs through the Makefile: `make setup`, `make demo`, `make live`, `make test`, `make lint`, `make down`.
- Docker: compose project `riptide`, host ports 9200 to 9299 only, 3.5 GB total with `mem_limit` on every service. Port 8123 belongs to an unrelated container: never use it.
- Never stop or remove containers this project did not start.
- No commit, push, account creation or secret without the owner asking.
- The web app (`web/`) uses a recent Next.js: read `node_modules/next/dist/docs/` before writing Next code.
