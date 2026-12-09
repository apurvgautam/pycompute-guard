# Requires a caller-supplied wheelhouse; no generated fixture data in context.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /build
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN --mount=type=bind,from=wheelhouse,target=/wheelhouse,ro \
    pip install --no-cache-dir --no-index --find-links=/wheelhouse '.[shared]'
WORKDIR /example
COPY examples/shared_native/app.py ./app.py
COPY examples/shared_compose/verify_mounts.py ./
USER 65534:65534
ENTRYPOINT ["python", "/example/verify_mounts.py", "app", "python", "/example/app.py", "--config", "/enrollment/shared.json"]
