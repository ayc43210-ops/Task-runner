FROM python:3.14-slim

# uv comes from its official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app

# 1) dependencies first, so this layer is cached until they change
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project

# 2) then the code
COPY README.md ./
COPY src ./src
RUN uv sync --frozen --no-dev

# default command: the API (workers will override this)
CMD ["uv", "run", "--no-sync", "uvicorn", "task_runner.api:app", "--host", "0.0.0.0"]