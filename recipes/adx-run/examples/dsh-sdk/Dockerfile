FROM node:24-bookworm-slim

ARG DSH_VERSION=0.3.0-rc.4
RUN npm install --global --no-audit --no-fund \
    --allow-scripts=@deepseek-ai/dsh-subprocess-local,koffi,node-pty,protobufjs \
    "@deepseek-ai/dsh@${DSH_VERSION}" \
    && npm cache clean --force

RUN groupadd --gid 10001 dsh \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin dsh \
    && mkdir -p /app /home/dsh/.dsh /home/dsh/workspace \
    && chown -R dsh:dsh /app /home/dsh

COPY --chown=dsh:dsh dsh_sdk_bridge.mjs /app/dsh_sdk_bridge.mjs

ENV HOME=/home/dsh \
    DSH_HOME=/home/dsh/.dsh \
    DSH_WORKSPACE=/home/dsh/workspace \
    DSH_PROFILE=sdk \
    PORT=8080

USER 10001:10001
WORKDIR /home/dsh/workspace

# Materialize the shipped sdk profile at build time with the same home and
# user the sandbox uses, so startup only resolves the model adapter and sessions.
RUN dsh --profile sdk --dump-default-config > /dev/null

EXPOSE 8080
ENTRYPOINT ["node", "/app/dsh_sdk_bridge.mjs"]
