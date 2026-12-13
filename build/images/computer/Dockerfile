# Build context: build/images. Pin BROWSER_IMAGE to the deployment M0 digest.
ARG BROWSER_IMAGE
FROM ${BROWSER_IMAGE} AS desktop-dependencies
USER 0:0
RUN set -eu; \
  apt-get -o Acquire::Retries=2 -o Acquire::http::Timeout=15 update; \
  DEBIAN_FRONTEND=noninteractive apt-get -o Acquire::Retries=2 -o Acquire::http::Timeout=15 install -y --no-install-recommends \
     xvfb xauth x11-utils xdotool xclip scrot openbox mousepad dbus-x11 python3 python3-pil python3-websockets python3-xlib; \
  rm -rf /var/lib/apt/lists/*
USER 10001:10001
COPY --chmod=0755 browser/adx-browser computer/adx-computer /usr/local/bin/
COPY --chmod=0755 computer/desktop.py computer/protocol.py computer/x11.py computer/openbox.xml /opt/adx-desktop/
CMD ["/usr/local/bin/adx-computer"]
