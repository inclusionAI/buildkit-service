# apt-cacher-ng for package-mirror (apt / yum / apk cache backend).
#
# Replaces sameersbn/apt-cacher-ng:3.7.4-20220421, whose bundled 3.7.4 build
# crashes under concurrency ("*** buffer overflow detected ***", SIGSEGV 139).
# Debian trixie ships apt-cacher-ng 3.7.5+ with those crash fixes.
#
# Rebuild only the Debian package. Keep toolchains out of the runtime image.
FROM debian:trixie-slim AS patched
WORKDIR /src
COPY header.patch /src/
RUN sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update \
    && apt-get install -y --no-install-recommends build-essential dpkg-dev patch \
    && apt-get build-dep -y --no-install-recommends apt-cacher-ng \
    && apt-get source apt-cacher-ng=3.7.5-1 \
    && cd apt-cacher-ng-3.7.5 \
    && patch --fuzz=0 -p1 < ../header.patch \
    && dpkg-buildpackage -B -us -uc \
    && cp ../apt-cacher-ng_*.deb /patched.deb

FROM debian:trixie-slim

COPY --from=patched /patched.deb /patched.deb
RUN apt-get update \
    && apt-get install -y --no-install-recommends /patched.deb ca-certificates \
    && rm /patched.deb \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/cache/apt-cacher-ng /var/log/apt-cacher-ng \
    && chown -R apt-cacher-ng:apt-cacher-ng /var/cache/apt-cacher-ng /var/log/apt-cacher-ng

COPY entrypoint.sh /usr/local/bin/apt-cacher-ng-entrypoint

RUN chmod +x /usr/local/bin/apt-cacher-ng-entrypoint

EXPOSE 3142

# ForeGround=1 keeps apt-cacher-ng as PID 1; every other setting comes from
# /etc/apt-cacher-ng/*.conf (the chart mounts zz-package-mirror.conf there).
CMD ["/usr/local/bin/apt-cacher-ng-entrypoint"]
