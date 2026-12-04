# The service's image: the API, the worker, webhook-admin, migrations and the test receiver.
# By default it runs the API and a worker together (webhook-api-and-worker), as on Render.
#
#   docker build -t webhook-delivery-service .
#
# Base images are pinned by digest, so a build uses exactly the images it was tested with.
# Dependabot proposes the updates (.github/dependabot.yml).

FROM ghcr.io/astral-sh/uv:0.9.14@sha256:fef8e5fb8809f4b57069e919ffcd1529c92b432a2c8d8ad1768087b0b018d840 AS uv

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS build
COPY --from=uv /uv /usr/local/bin/uv
# Compile to bytecode now, so that containers start faster. Copy files from uv's cache instead of
# linking them, as the cache is left behind. Use the image's Python, never a downloaded one.
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
# The dependencies first, exactly as locked, in a layer of their own: it is rebuilt only when
# they change, not with every change to the code.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY README.md ./
COPY src ./src
# The service itself, installed like a dependency, so that the image needs no source tree.
RUN uv sync --locked --no-dev --no-editable

FROM python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e
# Not root: the processes need no privileges, and none of them writes to disk.
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
# Migrations: `alembic upgrade head` in this directory.
COPY alembic.ini ./
COPY alembic ./alembic
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER app
# The API listens on $PORT, or 8000. For another process, give its command instead: webhook-api,
# webhook-worker, webhook-admin, webhook-receiver or alembic.
CMD ["webhook-api-and-worker", "--host", "0.0.0.0"]
