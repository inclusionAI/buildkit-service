# apt-cacher-ng for package-mirror (apt / yum / apk cache backend).
#
# Replaces sameersbn/apt-cacher-ng:3.7.4-20220421, whose bundled 3.7.4 build
# crashes under concurrency ("*** buffer overflow detected ***", SIGSEGV 139).
# Debian trixie ships apt-cacher-ng 3.7.5+ with those crash fixes.
#
# Both containers use this image: nginx admits managed paths, and acng owns
# the cache behind a loopback-only listener.
ARG BASE_IMAGE=debian:trixie-slim
FROM ${BASE_IMAGE}

RUN apt-get update \
    && apt-get install -y --no-install-recommends apt-cacher-ng nginx-light ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/cache/apt-cacher-ng /var/log/apt-cacher-ng \
    && chown -R apt-cacher-ng:apt-cacher-ng /var/cache/apt-cacher-ng /var/log/apt-cacher-ng

COPY entrypoint.sh /usr/local/bin/apt-cacher-ng-managed

RUN chmod +x /usr/local/bin/apt-cacher-ng-managed

EXPOSE 3142

# Start only with the chart's private managed config directory.
CMD ["/usr/local/bin/apt-cacher-ng-managed"]
