FROM python:3.12.15-slim-bookworm AS build
RUN python -m pip install --disable-pip-version-check --no-cache-dir uv==0.11.13
COPY source/ /src/
RUN uv pip install --system --prefix /opt/agent --no-cache /src

FROM python:3.12.15-slim-bookworm
ARG AGENT_CORE_REVISION
LABEL org.opencontainers.image.revision=$AGENT_CORE_REVISION
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=build /opt/agent/ /usr/local/
COPY probe.py /app/probe.py
RUN groupadd --gid 10001 adx-probe \
    && useradd --uid 10001 --gid 10001 --create-home adx-probe \
    && install -d -o adx-probe -g adx-probe /app/logs \
    && chmod 0644 /app/probe.py
USER 10001:10001
ENTRYPOINT ["python", "/app/probe.py"]
