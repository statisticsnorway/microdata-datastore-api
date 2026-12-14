FROM ghcr.io/astral-sh/uv:0.13.15-trixie-slim@sha256:2f16e3053e49ebb0289451eee8f645979427a6dadeb4e3e50e37257026513363 AS builder

WORKDIR /app
COPY pyproject.toml uv.lock /app/

RUN uv python install 3.13 
RUN uv export --locked --no-dev --no-emit-project -o requirements.txt
RUN uv pip install --system --target=/app/dependencies --only-binary :all: -r requirements.txt

# Create application user 
RUN groupadd --gid 180291 microdata \
    && useradd --uid 180291 --gid microdata microdata

# Production image
FROM gcr.io/distroless/python3-debian13:nonroot@sha256:ea9e345788506e3b546f48ac256f461ab4c98bd08360878ae27fb1ec500304f0
ARG COMMIT_ID
ENV COMMIT_ID=$COMMIT_ID

WORKDIR /app
COPY datastore_api datastore_api
COPY migrations migrations

COPY --from=builder /app/dependencies /app/dependencies
COPY --from=builder /etc/passwd /etc/passwd
COPY --from=builder /etc/group /etc/group

USER microdata
ENV PYTHONPATH "${PYTHONPATH}:/app:/app/dependencies"
CMD ["-m", "gunicorn", "--no-control-socket", "-k", "uvicorn.workers.UvicornWorker", "--logger-class", "datastore_api.config.logging.gunicorn.CustomLogger", "datastore_api.main:app", "--preload", "--workers", "2", "--bind", "0.0.0.0:8000"] 
