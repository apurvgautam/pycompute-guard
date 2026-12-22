# The approved CPython 3.12 slim digest and wheelhouse are external inputs.
ARG PYTHON_BASE_DIGEST
FROM docker.io/library/python:3.12-slim@sha256:${PYTHON_BASE_DIGEST}
ARG PYTHON_BASE_DIGEST

ENV PYTHONSAFEPATH=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=""
WORKDIR /fixture
RUN --network=none --mount=type=bind,from=wheelhouse,source=.,target=/wheelhouse,ro \
    python -I -c 'import os, re; assert re.fullmatch("[0-9a-f]{64}", os.environ["PYTHON_BASE_DIGEST"])' \
    && python -I -m pip install --disable-pip-version-check --no-cache-dir --no-index \
       --find-links=/wheelhouse --only-binary=:all: --require-hashes -r /wheelhouse/requirements.lock \
    && python -I -m pip check \
    && python -I -c 'import h11, httpx, pycompute_guard'
COPY --chmod=0444 examples/shared_kubernetes/workload.py /fixture/workload.py
USER 65534:65534
CMD ["python", "/fixture/workload.py", "pod", "peer"]
