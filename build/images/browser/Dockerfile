FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG DEBIAN_SNAPSHOT=20261206T000000Z
ARG CHROMIUM_VERSION=156.0.8078.129-1~deb13u1
RUN set -eu; \
    rm /etc/apt/sources.list.d/debian.sources; \
    printf 'deb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg check-valid-until=no] http://snapshot.debian.org/archive/debian/%s/ trixie main\ndeb [signed-by=/usr/share/keyrings/debian-archive-keyring.gpg check-valid-until=no] http://snapshot.debian.org/archive/debian-security/%s/ trixie-security main\n' "$DEBIAN_SNAPSHOT" "$DEBIAN_SNAPSHOT" > /etc/apt/sources.list; \
    apt-get -o Acquire::Retries=3 update; \
    DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=3 install -y --no-install-recommends \
      "chromium=$CHROMIUM_VERSION" "chromium-sandbox=$CHROMIUM_VERSION" \
      nginx-light bash passwd util-linux curl ca-certificates fonts-liberation fonts-noto-cjk; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd -g 10001 browser; useradd -m -u 10001 -g browser -s /bin/bash browser; \
    test "$(stat -c '%u:%g:%a' /usr/lib/chromium/chrome-sandbox)" = 0:0:4755; \
    /usr/bin/chromium --version; /usr/sbin/nginx -v
RUN install -d -m 0700 -o browser -g browser /var/lib/adx-browser
COPY --chmod=0755 adx-browser /usr/local/bin/adx-browser
USER 10001:10001
CMD ["/usr/local/bin/adx-browser"]
