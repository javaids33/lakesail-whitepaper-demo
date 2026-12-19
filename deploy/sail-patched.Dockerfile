# Sail at the commit in HANDOFF.md plus the patch in upstream/, built and unit tested in a container.
# Nothing is installed on the host. Cache mounts keep cargo's work between attempts.
#
#   docker build -f deploy/sail-patched.Dockerfile --target test .     unit tests
#   docker build -f deploy/sail-patched.Dockerfile --target fmt .      format check (also: clippy)
#   docker build -f deploy/sail-patched.Dockerfile --target pytest .   Sail's own Python test
#   docker build -f deploy/sail-patched.Dockerfile -t exectable-sail-patched .
FROM rust:1.99.1-trixie AS source
RUN apt-get update && apt-get install -y --no-install-recommends python3-dev python3-venv unzip \
    && rm -rf /var/lib/apt/lists/*
# The protoc release that Sail's CI pins.
ADD https://github.com/protocolbuffers/protobuf/releases/download/v35.0/protoc-35.0-linux-x86_64.zip /tmp/protoc.zip
RUN unzip -q /tmp/protoc.zip -d /usr/local 'bin/*' 'include/*' && chmod -R a+rX /usr/local/include
RUN git clone --filter=blob:none https://github.com/lakehq/sail /sail \
    && git -C /sail checkout -q da64249b745057df4ad1b565ff0bb0633f55153c
WORKDIR /sail
COPY upstream/sail-preserve-puffin-blobs*.patch /tmp/sail.patch
RUN git apply /tmp/sail.patch
# A development build: quicker to compile, slower to run. Not for benchmarks.
ENV CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=8

FROM source AS test
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/sail/target \
    cargo test -p sail-iceberg --lib -- puffin stats

FROM source AS fmt
RUN rustup toolchain install nightly --profile minimal --component rustfmt
RUN cargo +nightly fmt --check

FROM source AS clippy
RUN rustup component add clippy
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/sail/target \
    cargo clippy -p sail-iceberg --all-targets --all-features -- -D warnings

FROM source AS wheel
RUN python3 -m venv /venv && /venv/bin/pip install --no-cache-dir 'maturin>=1.0,<2.0'
RUN --mount=type=cache,target=/usr/local/cargo/registry --mount=type=cache,target=/sail/target \
    /venv/bin/maturin build --profile dev --compatibility linux --out /wheels

# Separate from the wheel, so that the two can be built at the same time.
FROM python:3.12-slim AS pytest-deps
COPY --from=source /sail/pyproject.toml /tmp/
RUN python -c "import tomllib; p = tomllib.load(open('/tmp/pyproject.toml', 'rb')); \
    print('\n'.join(p['project']['optional-dependencies']['test']))" > /tmp/test.txt \
    && pip install --no-cache-dir -r /tmp/test.txt

FROM pytest-deps AS pytest
COPY --from=wheel /wheels /wheels
RUN pip install --no-cache-dir --no-deps /wheels/*.whl
# The wheel leaves out the development tests, so take them from the source.
COPY --from=source /sail/python/pysail/tests /usr/local/lib/python3.12/site-packages/pysail/tests
COPY --from=source /sail/python/pysail/testing /usr/local/lib/python3.12/site-packages/pysail/testing
RUN python -m pytest -p no:cacheprovider -v --pyargs pysail.tests._dev.spark.iceberg.test_iceberg_stats

# Same base and dependencies as deploy/Dockerfile, with the patched Sail in place of 0.8.0.
FROM python:3.12-slim AS server
COPY deploy/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY --from=wheel /wheels /wheels
RUN pip install --no-cache-dir --no-deps --force-reinstall /wheels/*.whl
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
COPY exectable /app/exectable
