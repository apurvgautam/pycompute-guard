# Requires a caller-supplied wheelhouse containing the build/runtime dependencies.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN --mount=type=bind,from=wheelhouse,target=/wheelhouse,ro \
    pip install --no-cache-dir --no-index --find-links=/wheelhouse '.[coordinator]'
WORKDIR /example
COPY examples/shared_compose/app.py examples/shared_compose/observe.py examples/shared_compose/verify_mounts.py ./
USER 65534:65534
