# syntax=docker/dockerfile:1.7
# Tasks-only image for Azure Container Apps Jobs.
FROM python:3.14-slim-bookworm@sha256:a3974109d36f164ca70024bc0d0828ac706e4ccda849f8638d879e91f79e90ec

WORKDIR /app
RUN addgroup --system app && adduser --system --ingroup app app

ARG CONTRACTS_VERSION=3.35.0
ARG RUNTIME_COMMON_VERSION=3.15.0

COPY requirements.lock.txt ./
RUN --mount=type=secret,id=pipconfig,target=/etc/pip.conf,required=false \
    pip install --no-cache-dir -r requirements.lock.txt

RUN --mount=type=secret,id=pipconfig,target=/etc/pip.conf,required=false \
    pip install --no-cache-dir \
    "asset-allocation-contracts==${CONTRACTS_VERSION}" \
    "asset-allocation-runtime-common==${RUNTIME_COMMON_VERSION}"

COPY pyproject.toml README.md ./
COPY alpaca/ alpaca/
COPY alpha_vantage/ alpha_vantage/
COPY core/ core/
COPY massive_provider/ massive_provider/
COPY monitoring/ monitoring/
COPY tasks/ tasks/
RUN --mount=type=secret,id=pipconfig,target=/etc/pip.conf,required=false \
    pip install --no-cache-dir .

USER app
CMD ["python", "-c", "print('asset-allocation task image: specify a job command (e.g., python -m tasks.market_data.bronze_market_data)')"]
