# rtc-node images from the release binaries CI builds (.github/workflows/build.yml): linux/amd64
# and linux/arm64 (static musl, on an empty base) and windows/amd64 (nanoserver). The build
# context holds the binaries as bin/<os>-<arch>/rtc-node[.exe]. No RUN steps, so every platform
# builds on one Linux runner.
#
# State (identity, ledger, Tor) lives in the /data volume. The default image updates its binary
# from the nightly release hourly (rtc-node's --auto-update); the binary's directory belongs to
# the node's user so it can swap it. A new container starts from the image's binary again and
# catches up within the hour. VARIANT=-immutable builds the image that never does (tags
# `immutable` and `<commit>`): pull a newer image to update. The WebSocket API listens on 7700 in
# the container: publish it on the host's loopback only, or set --token.

ARG TARGETOS
ARG VARIANT=

# Root certificates for HTTPS (nodetrust's ACME issuer, crash reports), and an unprivileged
# user: Arti checks who owns its directories, so it needs passwd and group files.
FROM --platform=$BUILDPLATFORM alpine:3.20 AS base
RUN apk add --no-cache ca-certificates \
    && addgroup -S -g 1000 rtc && adduser -S -D -H -u 1000 -G rtc rtc \
    && mkdir -p /data /opt/rtc-node && chown rtc:rtc /data /opt/rtc-node && chmod 700 /data

FROM scratch AS linux
ARG TARGETARCH
COPY --from=base /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=base /etc/passwd /etc/group /etc/
COPY --from=base --chown=1000:1000 /data /data
COPY --from=base --chown=1000:1000 /opt/rtc-node /opt/rtc-node
COPY --chown=1000:1000 bin/linux-${TARGETARCH}/rtc-node /opt/rtc-node/rtc-node
USER rtc
VOLUME /data
# libp2p (QUIC and TCP), secure websockets for browsers, the app API.
EXPOSE 4001/udp 4001/tcp 4443/tcp 7700/tcp
ENTRYPOINT ["/opt/rtc-node/rtc-node", "--state-dir", "/data"]
CMD ["--ws-listen", "0.0.0.0:7700", "--port", "4001"]

FROM linux AS linux-immutable
ENTRYPOINT ["/opt/rtc-node/rtc-node", "--state-dir", "/data", "--auto-update", "false"]
CMD ["--ws-listen", "0.0.0.0:7700", "--port", "4001"]

FROM mcr.microsoft.com/windows/nanoserver:ltsc2022 AS windows
COPY bin/windows-amd64/rtc-node.exe C:/rtc-node/rtc-node.exe
VOLUME C:/data
EXPOSE 4001/udp 4001/tcp 4443/tcp 7700/tcp
ENTRYPOINT ["C:\\rtc-node\\rtc-node.exe", "--state-dir", "C:\\data"]
CMD ["--ws-listen", "0.0.0.0:7700", "--port", "4001"]

FROM windows AS windows-immutable
ENTRYPOINT ["C:\\rtc-node\\rtc-node.exe", "--state-dir", "C:\\data", "--auto-update", "false"]
CMD ["--ws-listen", "0.0.0.0:7700", "--port", "4001"]

FROM ${TARGETOS}${VARIANT}
