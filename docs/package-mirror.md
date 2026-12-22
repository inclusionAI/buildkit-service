# Package Mirror

The package mirror is an in-cluster package cache that accelerates pip, npm,
apt, yum/dnf, apk, git, Maven, and Docker/BuildKit `FROM` image pulls.

> For the build service itself, see [buildctl-batch.md](buildctl-batch.md) (batch
> CLI) and [buildctl-daemon.md](buildctl-daemon.md) (HTTP API).

Use the minimal setup below in your images. By default the Services live in the `package-mirror` namespace and listen on port 80. If you set `packageMirror.namespaceOverride`, use that namespace in the client URLs and in the BuildKit release's registry mirror values.

By default (`packageMirror.aptYum.networkPolicy.enabled=true`), the chart
renders `package-mirror-apt-ingress` to restrict the APT/YUM/APK port to the
BuildKit worker Pods in the same release plus explicit namespace and Pod label
pairs in `packageMirror.aptYum.trustedSetupClients`. For a mirror-only release
(`buildkit.enabled=false`), pass `-f ./chart/values-separate-workers.yaml` (or
configure `trustedSetupClients`); rendering fails fast by default if no trusted
clients are configured unless `packageMirror.aptYum.networkPolicy.allowNoClients=true`
or `packageMirror.aptYum.networkPolicy.enabled=false` is explicitly set (the
latter acts as an instant NetworkPolicy-only escape hatch with zero Pod
restarts). The optional `packageMirror.networkPolicy.enabled` policy controls
the other backends.

The cache Services are unauthenticated plain HTTP endpoints intended only for
a trusted cluster network. Do not expose them publicly. Use Kubernetes
NetworkPolicy (or your CNI's equivalent) to restrict clients, and use HTTPS for
all external upstreams where the selected cache protocol supports it.

| Type | Address |
|------|---------|
| pip | `http://pip.package-mirror.svc.cluster.local/index/` |
| npm | `http://npm.package-mirror.svc.cluster.local/` |
| apt / yum / dnf | `http://apt-yum.package-mirror.svc.cluster.local` |
| apk | `http://apk.package-mirror.svc.cluster.local/alpine` |
| git | `http://git.package-mirror.svc.cluster.local` |
| Maven | `http://maven.package-mirror.svc.cluster.local/releases/` |
| Docker registry | Configured transparently on the BuildKit side; Dockerfiles keep their original `FROM` lines |
| metrics | `http://metrics.package-mirror.svc.cluster.local/metrics` |

## Minimal Dockerfile setup

Add this block to your image. The script writes generic client configs and only
configures package managers that actually exist in the base image. apt and apk
can fall back at the config level; pip, npm, and git use command-level fallbacks
(see per-tool usage below).

```dockerfile
RUN set -eux; \
    if [ "$(id -u)" != 0 ]; then echo "package mirror setup must run as root before USER switch" >&2; exit 1; fi; \
    PIP=pip.package-mirror.svc.cluster.local; \
    NPM=npm.package-mirror.svc.cluster.local; \
    AY=apt-yum.package-mirror.svc.cluster.local; \
    APK=apk.package-mirror.svc.cluster.local; \
    APT_DEBIAN=http://deb.debian.org/debian; \
    APT_DEBIAN_SECURITY=http://security.debian.org/debian-security; \
    APT_UBUNTU=http://archive.ubuntu.com/ubuntu; \
    if command -v pip >/dev/null 2>&1 || command -v pip3 >/dev/null 2>&1; then \
      printf '[global]\nindex-url = http://%s/index/\ntrusted-host = %s\ntimeout = 30\nretries = 3\n' "$PIP" "$PIP" > /etc/pip.conf; \
    fi; \
    if command -v npm >/dev/null 2>&1; then \
      mkdir -p /root; \
      printf 'registry=http://%s/\nfetch-retries=3\nfetch-timeout=60000\nfetch-retry-maxtimeout=30000\n' "$NPM" > /etc/npmrc; \
      printf 'registry=http://%s/\nfetch-retries=3\nfetch-timeout=60000\nfetch-retry-maxtimeout=30000\n' "$NPM" > /root/.npmrc; \
    fi; \
    if command -v apt-get >/dev/null 2>&1; then \
      mkdir -p /etc/apt/apt.conf.d /usr/local/bin; \
      APT_DEFAULT="$APT_DEBIAN"; \
      if [ -r /etc/os-release ]; then . /etc/os-release; [ "${ID:-}" = ubuntu ] && APT_DEFAULT="$APT_UBUNTU" || true; fi; \
      for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources; do \
        [ -f "$f" ] || continue; \
        for h in "$AY" "$AY:80" apt-yum.package-mirror.svc apt-yum.package-mirror.svc:80 apt-yum.package-mirror apt-yum.package-mirror:80; do \
          sed -i \
            -e "s#http://$h/debian-security#${APT_DEBIAN_SECURITY}#g" \
            -e "s#https://$h/debian-security#${APT_DEBIAN_SECURITY}#g" \
            -e "s#http://$h/debian#${APT_DEBIAN}#g" \
            -e "s#https://$h/debian#${APT_DEBIAN}#g" \
            -e "s#http://$h/ubuntu#${APT_UBUNTU}#g" \
            -e "s#https://$h/ubuntu#${APT_UBUNTU}#g" \
            -e "s#http://$h/ #${APT_DEFAULT} #g" \
            -e "s#https://$h/ #${APT_DEFAULT} #g" \
            -e "s#http://$h #${APT_DEFAULT} #g" \
            -e "s#https://$h #${APT_DEFAULT} #g" \
            -e "s#http://$h/\$#${APT_DEFAULT}#g" \
            -e "s#https://$h/\$#${APT_DEFAULT}#g" \
            -e "s#http://$h\$#${APT_DEFAULT}#g" \
            -e "s#https://$h\$#${APT_DEFAULT}#g" \
            "$f"; \
        done; \
      done; \
      printf '%s\n' \
        '#!/bin/sh' \
        "H=$AY" \
        'case "${1:-}" in' \
        '  http://deb.debian.org/debian|http://deb.debian.org/debian/*|http://deb.debian.org:80/debian|http://deb.debian.org:80/debian/*) ;;' \
        '  http://security.debian.org/debian-security|http://security.debian.org/debian-security/*|http://security.debian.org:80/debian-security|http://security.debian.org:80/debian-security/*) ;;' \
        '  http://deb.debian.org/debian-security|http://deb.debian.org/debian-security/*|http://deb.debian.org:80/debian-security|http://deb.debian.org:80/debian-security/*) ;;' \
        '  http://archive.ubuntu.com/ubuntu|http://archive.ubuntu.com/ubuntu/*|http://archive.ubuntu.com:80/ubuntu|http://archive.ubuntu.com:80/ubuntu/*) ;;' \
        '  http://security.ubuntu.com/ubuntu|http://security.ubuntu.com/ubuntu/*|http://security.ubuntu.com:80/ubuntu|http://security.ubuntu.com:80/ubuntu/*) ;;' \
        '  *) echo DIRECT; exit 0 ;;' \
        'esac' \
        'if command -v bash >/dev/null 2>&1 && command -v timeout >/dev/null 2>&1 && timeout 2 bash -c "</dev/tcp/$H/80" 2>/dev/null; then' \
        '  echo "http://$H"' \
        'else' \
        '  echo DIRECT' \
        'fi' > /usr/local/bin/apt-proxy-detect; \
      chmod +x /usr/local/bin/apt-proxy-detect; \
      printf 'Acquire::http::Proxy-Auto-Detect "/usr/local/bin/apt-proxy-detect";\nAcquire::https::Proxy "DIRECT";\n' > /etc/apt/apt.conf.d/01proxy; \
      printf 'Acquire::http::Timeout "30";\nAcquire::Retries "3";\n' > /etc/apt/apt.conf.d/80retries; \
    fi; \
    for f in /etc/dnf/dnf.conf /etc/yum.conf; do \
      [ -f "$f" ] && printf '\ntimeout=30\nretries=3\n' >> "$f" || true; \
    done; \
    if [ -f /etc/alpine-release ]; then \
      av=$(cut -d. -f1,2 /etc/alpine-release); \
      case "$av" in [0-9]*) v=v$av ;; *) v=$av ;; esac; \
      printf 'http://%s/alpine/%s/main\nhttp://%s/alpine/%s/community\nhttp://dl-cdn.alpinelinux.org/alpine/%s/main\nhttp://dl-cdn.alpinelinux.org/alpine/%s/community\n' "$APK" "$v" "$APK" "$v" "$v" "$v" > /etc/apk/repositories; \
    fi
```

This script requires root; place it before any `USER` switch in the Dockerfile.

The apt section uses the recommended **proxy mode**:
`Acquire::http::Proxy-Auto-Detect` routes only the managed HTTP repository
aliases (`deb.debian.org/debian`, `security.debian.org/debian-security`,
`deb.debian.org/debian-security`, `archive.ubuntu.com/ubuntu`,
`security.ubuntu.com/ubuntu`) to `apt-yum` while returning `DIRECT` for
unmanaged/third-party HTTP URLs, and `Acquire::https::Proxy "DIRECT";` ensures
HTTPS repositories never send `CONNECT` tunnels to the mirror (which rejects
`CONNECT` with `403`). `/etc/apt/sources.list` and
`/etc/apt/sources.list.d/*.sources` keep pointing at real upstreams. The script
scans both classic `.list` and deb822 `.sources` files; if an earlier layer
already rewrote sources to `apt-yum.package-mirror.svc.cluster.local` (with or
without `:80`), it restores the real upstream to avoid self-referential
requests. `apt-proxy-detect` runs with `/bin/sh`; if the image lacks `bash` or
`timeout` it returns `DIRECT` instead of breaking `apt-get update`. Note that
APT caches `Proxy-Auto-Detect` results per target host (not per full path)
within a single invocation: for the built-in Debian/Ubuntu hosts all standard
paths on a given host are managed, while if a single custom host mixes managed
and unmanaged paths on HTTP, either register the extra path in
`packageMirror.aptYum.extraAliases` / `extraRoutes` or serve the unmanaged path
over HTTPS (`DIRECT`).

Default restore targets: Debian `http://deb.debian.org/debian`, Debian Security
`http://security.debian.org/debian-security`, Ubuntu
`http://archive.ubuntu.com/ubuntu`. If your environment requires a fixed
corporate upstream mirror, change `APT_DEBIAN` / `APT_DEBIAN_SECURITY` /
`APT_UBUNTU` at the top of the script. Do NOT additionally rewrite sources to
`http://apt-yum.package-mirror.svc.cluster.local/debian` or `.../ubuntu`.

Without this restoration, apt requests can become self-referential ("access
apt-yum through the apt-yum proxy"), typically failing with
`500 Domain Not Found`, `TooManyRequests`, or
`Remote end closed connection`.

yum/dnf fallback requires per-repo multi-`baseurl` configuration that a generic
snippet cannot infer reliably; see the yum/dnf section below.

Environment-variable style is also supported:

```dockerfile
ENV PIP_INDEX_URL=http://pip.package-mirror.svc.cluster.local/index/ \
    PIP_TRUSTED_HOST=pip.package-mirror.svc.cluster.local \
    PIP_DEFAULT_TIMEOUT=30 \
    PIP_RETRIES=3 \
    NPM_CONFIG_REGISTRY=http://npm.package-mirror.svc.cluster.local/ \
    NPM_CONFIG_FETCH_RETRIES=3 \
    NPM_CONFIG_FETCH_TIMEOUT=60000
```

## Per-tool usage

### pip

```bash
pip install \
  --index-url http://pip.package-mirror.svc.cluster.local/index/ \
  --trusted-host pip.package-mirror.svc.cluster.local \
  --timeout 30 --retries 3 \
  requests || pip install \
  --index-url https://pypi.org/simple/ \
  --timeout 30 --retries 3 \
  requests
```

Do not use public PyPI as `extra-index-url` for fallback: pip considers all
configured indexes together, so a higher-version public package can shadow an
internal package with the same name. The command-level fallback above queries
one index at a time.

### npm

```bash
npm install \
  --registry http://npm.package-mirror.svc.cluster.local/ \
  --fetch-retries 3 \
  --fetch-timeout 60000 \
  lodash || npm install \
  --registry https://registry.npmjs.org/ \
  --fetch-retries 3 \
  --fetch-timeout 60000 \
  lodash
```

Or as global config:

```bash
npm config set registry http://npm.package-mirror.svc.cluster.local/
npm config set fetch-retries 3
npm config set fetch-timeout 60000
```

npm supports a single registry only; use the `cmd || fallback` pattern above
for fallback.

### apt

Recommended proxy mode: keep real upstreams in sources, use
`Proxy-Auto-Detect` to route only managed HTTP aliases through `apt-yum` (with
automatic `DIRECT` fallback when unreachable or for third-party repos), and set
`Acquire::https::Proxy "DIRECT";` so HTTPS sources connect directly rather than
attempting rejected `CONNECT` tunnels. Note that APT caches `Proxy-Auto-Detect`
decisions per host within an invocation.

```bash
cat > /usr/local/bin/apt-proxy-detect <<'EOF'
#!/bin/sh
H=apt-yum.package-mirror.svc.cluster.local
case "${1:-}" in
  http://deb.debian.org/debian|http://deb.debian.org/debian/*|http://deb.debian.org:80/debian|http://deb.debian.org:80/debian/*) ;;
  http://security.debian.org/debian-security|http://security.debian.org/debian-security/*|http://security.debian.org:80/debian-security|http://security.debian.org:80/debian-security/*) ;;
  http://deb.debian.org/debian-security|http://deb.debian.org/debian-security/*|http://deb.debian.org:80/debian-security|http://deb.debian.org:80/debian-security/*) ;;
  http://archive.ubuntu.com/ubuntu|http://archive.ubuntu.com/ubuntu/*|http://archive.ubuntu.com:80/ubuntu|http://archive.ubuntu.com:80/ubuntu/*) ;;
  http://security.ubuntu.com/ubuntu|http://security.ubuntu.com/ubuntu/*|http://security.ubuntu.com:80/ubuntu|http://security.ubuntu.com:80/ubuntu/*) ;;
  *) echo DIRECT; exit 0 ;;
esac
if command -v bash >/dev/null 2>&1 && command -v timeout >/dev/null 2>&1 && timeout 2 bash -c "</dev/tcp/$H/80" 2>/dev/null; then
  echo "http://$H"
else
  echo DIRECT
fi
EOF
chmod +x /usr/local/bin/apt-proxy-detect

cat > /etc/apt/apt.conf.d/01proxy <<'EOF'
Acquire::http::Proxy-Auto-Detect "/usr/local/bin/apt-proxy-detect";
Acquire::https::Proxy "DIRECT";
EOF

cat > /etc/apt/apt.conf.d/80retries <<'EOF'
Acquire::http::Timeout "30";
Acquire::Retries "3";
EOF

apt-get update
```

Never rewrite sources to `apt-yum.package-mirror.svc.cluster.local` and
configure `Acquire::http::Proxy` / `Proxy-Auto-Detect` at the same time — pick
one. `apt-yum` is an HTTP proxy for Debian/Ubuntu upstreams; it is not itself a
Debian repository rooted at `/debian` or `/ubuntu`. Use proxy mode for those
distributions.

Wrong:

```text
# Do not combine these
deb http://apt-yum.package-mirror.svc.cluster.local/debian bookworm main
Acquire::http::Proxy "http://apt-yum.package-mirror.svc.cluster.local";
```

Right:

```text
# Sources keep the real upstream; only the proxy is configured
deb http://deb.debian.org/debian bookworm main
Acquire::http::Proxy-Auto-Detect "/usr/local/bin/apt-proxy-detect";
```

### yum / dnf

```ini
# In the repo section; the second baseurl is the fallback upstream
baseurl=http://apt-yum.package-mirror.svc.cluster.local/centos/$releasever/os/$basearch/
        http://mirror.centos.org/centos/$releasever/os/$basearch/
timeout=30
retries=3
```

yum/dnf `proxy=` accepts a single proxy only; use multiple `baseurl` entries
for fallback.

### apk

```bash
v=v$(cut -d. -f1,2 /etc/alpine-release)
cat > /etc/apk/repositories <<EOF
http://apk.package-mirror.svc.cluster.local/alpine/$v/main
http://apk.package-mirror.svc.cluster.local/alpine/$v/community
http://dl-cdn.alpinelinux.org/alpine/$v/main
http://dl-cdn.alpinelinux.org/alpine/$v/community
EOF
apk update
```

### git

Use the mirror URL explicitly:

```bash
git clone http://git.package-mirror.svc.cluster.local/cache/github.com/opencontainers/runc.git
```

To refresh upstream refs on later `fetch`es, switch the remote to `/fresh/`:

```bash
git -C runc remote set-url origin \
  http://git.package-mirror.svc.cluster.local/fresh/github.com/opencontainers/runc.git
git -C runc fetch --prune --tags
```

Or rewrite only GitHub transparently:

```bash
git config --global \
  url."http://git.package-mirror.svc.cluster.local/github.com/".insteadOf \
  "https://github.com/"
```

Transparent rewriting does not fall back automatically; use a command-level
fallback:

```bash
git_clone_with_fallback() {
  mirror_host=${GIT_MIRROR_HOST:-git.package-mirror.svc.cluster.local}
  url=$1; shift
  case "$url" in http://*|https://*) ;; *) git clone "$url" "$@"; return $? ;; esac
  rest=${url#*://}; host=${rest%%/*}; path=${rest#*/}
  case "$path" in *.git|*.git/*) ;; *) git clone "$url" "$@"; return $? ;; esac
  git clone "http://$mirror_host/cache/$host/$path" "$@" || git clone "$url" "$@"
}

git_clone_with_fallback https://github.com/opencontainers/runc.git /src/runc
```

### Maven

Point Maven at the in-cluster repository through a global `settings.xml`.
[Reposilite](https://reposilite.com/) serves it as a read-only proxy cache in
front of Maven Central:

```dockerfile
RUN set -eux; \
    if command -v mvn >/dev/null 2>&1; then \
      mkdir -p /root/.m2; \
      printf '%s\n' \
        '<?xml version="1.0"?>' \
        '<settings>' \
        '  <mirrors>' \
        '    <mirror>' \
        '      <id>package-mirror-maven</id>' \
        '      <mirrorOf>central</mirrorOf>' \
        '      <url>http://maven.package-mirror.svc.cluster.local/releases/</url>' \
        '    </mirror>' \
        '  </mirrors>' \
        '</settings>' > /root/.m2/settings.xml; \
    fi
```

Gradle uses an init script instead:

```groovy
// /root/.gradle/init.gradle
allprojects {
    repositories {
        maven {
            url 'http://maven.package-mirror.svc.cluster.local/releases/'
            allowInsecureProtocol = true
        }
    }
}
```

This cache exists primarily to absorb **Maven Central rate limiting**. Central
enforces consumption limits and answers `429 Too Many Requests` when an egress
path generates enough aggregate traffic; because usage is aggregated per public
network address, unrelated jobs sharing the same NAT/VPN/CI egress can trip the
limit for each other. Retrying harder makes 429 blocks longer (up to 24 hours),
so the supported fix is to stop sending per-build requests upstream at all.
Routing builds through this cache does that.

#### Measured upstream reduction

Request counts below were measured against a logging upstream that records every
request the cache forwards, with `store: true`:

| Scenario | Client requests | Upstream requests |
| --- | --- | --- |
| One warm artifact, 50 sequential | 50 | **0** |
| One warm artifact, 50 concurrent | 50 | **0** |
| 20 cold artifacts, 5 sequential passes each | 100 | **40** (2 per artifact) |
| 20 cold artifacts, 5 concurrent passes each | 100 | **65** (cold-start fan-out) |

Two properties matter for capacity planning:

- **Warm reads never reach upstream.** Once an artifact is cached, any number of
  builds resolving it costs Central nothing. This is the steady state, and it is
  what removes the 429 pressure.
- **Cold start fans out under concurrency.** When several builds request the same
  *uncached* artifact simultaneously, each in-flight request misses the cache and
  forwards upstream, so the first minutes after a cache wipe or a large dependency
  bump cost more upstream requests than the same load would serially. It still
  beats no cache at all (65 vs 100 above), and it self-corrects within one pass.
  To blunt it, pre-warm a fresh cache during a quiet window
  (`mvn -B dependency:go-offline` in a warm-up job) rather than on the critical
  path of a large parallel build, and prefer persistence so wipes are rare.

Correctness is unaffected: in the concurrent cold-start tests every client
received `200` with identical content.

Notes:

- **Maven has no reliable client-level fallback.** Mirror semantics are complex
  and listing two mirrors makes Maven try them in sequence, which amplifies
  upstream traffic. Rely on the server side instead: the cache falls back to the
  configured upstream itself, and propagates a genuine upstream `429` rather
  than masking it as a missing artifact.
- This backend is **read-only**: it proxies and caches downloads but does not
  host published artifacts, and it requires no access token. For publishing
  internal artifacts, add a separate hosted repository and token separately.
- The Maven cache is the one backend whose **persistence defaults matter most**.
  Like the others it starts on a node-local `emptyDir`, but a cold Maven cache
  means every artifact is refetched from upstream — the traffic this backend
  exists to remove. Enable `packageMirror.maven.persistence.enabled=true` for
  any environment that depends on the cache. On clusters that run the official
  image as a non-root user, also set `packageMirror.podSecurityContext.fsGroup`
  so the volume is writable.
- `--mount=type=cache,target=/root/.m2/repository` further speeds up repeated
  builds, but its cache is node-local and is not shared across buildkitd
  workers. It complements, but does not replace, the cluster cache.
- Only Maven Central is proxied by default. For Android or Gradle Plugin Portal
  dependencies, add a second repository rather than stacking mirrors onto the
  same one — sequential mirror lookup makes a miss on the first mirror cost a
  wasted upstream round trip on every request.

### Docker registry / BuildKit `FROM`

Dockerfile `FROM` pulls use buildkitd's registry mirror configuration. Keep the original registry names in the Dockerfile.

```dockerfile
FROM ubuntu:22.04
FROM registry.example.com/ns/image:tag
```

BuildKit tries the configured in-cluster registry cache before the origin. See the [two-release deployment guide](buildctl-batch.md#two-helm-releases) for the settings on both sides and [how to verify the route](buildctl-batch.md#verify-registry-routing).

## Fallback when the mirror is unavailable

| Type | Recommendation |
|------|----------------|
| pip | Command-level: install from the mirror, then retry with `--index-url https://pypi.org/simple/`. Do not combine private and public indexes with `extra-index-url`. |
| npm | Command-level: `npm install || npm install --registry https://registry.npmjs.org/`. |
| apt | Proxy mode with `Proxy-Auto-Detect` returning `DIRECT` when unreachable. |
| yum / dnf | List both mirror and upstream in `baseurl`. |
| apk | List both mirror and upstream in `/etc/apk/repositories`. |
| git | Use `git_clone_with_fallback` above. |
| Maven | Server-side: the cache falls back to its configured upstream itself, and returns a real upstream `429` instead of hiding it. Prefer this over a client-side second mirror. |
| BuildKit | Keep the origin registry in `FROM`. BuildKit tries the configured mirror before the origin. |

## Metrics

```bash
curl http://metrics.package-mirror.svc.cluster.local/metrics
```

Common metrics:

| Metric | Meaning |
|--------|---------|
| `package_mirror_backend_up{backend}` | Backend health, 1 = up. |
| `package_mirror_cache_files{backend}` | Cached file count. |
| `package_mirror_cache_used_bytes{backend}` | Cache bytes used. |
| `package_mirror_cache_total_bytes{backend}` | Filesystem capacity of the cache. |
| `package_mirror_apt_cache_hits` / `_misses` | apt request-level hit/miss counts (parsed from acng access log). |
| `package_mirror_apt_bytes_out_total` / `_in_total` | Bytes served to clients / fetched from upstream; byte hit ratio = 1 - in/out. |

Maven exposes per-Pod cache gauges through the `maven-metrics` Service on port 9300. Each registry mirror exposes Distribution request metrics on port 5001 and cache size gauges on port 9300 through its `registry-<name>-metrics` Service. These are the default ports and Service names.

With separate releases, scrape the mirror Services' Pod endpoints directly. When a single release manages both BuildKit and Package Mirror, its enabled metrics aggregator includes the mirror targets. On that aggregator's `/metrics` endpoint, `metrics_aggregator_scrape_up{target="package_mirror_maven"}` reports whether the Maven scrape succeeded.

## Deployment internals

The shared Helm chart deploys these workloads when `packageMirror.enabled` is set. Plan their replica counts and storage independently.

| Backend | Default workload | Scaling and cache lifecycle |
|---------|------------------|-----------------------------|
| pip, npm, apt/yum/dnf, apk | Main `package-mirror` Deployment, with the metrics sidecar | Optional HPA. Replicas use independent local caches by default. |
| Git | `package-mirror-git` Deployment | Fixed replica count. Each replica keeps its own Git cache by default. |
| Maven | `package-mirror-maven` Deployment running Reposilite | One replica by default. The optional PVC retains the cache across Pod replacement. |
| Registry | One Docker Distribution StatefulSet per selected upstream in `registries` | Fixed replica count and native proxy TTL. Each replica can create its own PVC, which the chart deletes on scale-down. |

Every backend gets its own Service (own DNS name, port 80).

The chart can create `PodDisruptionBudget`s (`maxUnavailable: 1`) for the main
Deployment, git-cache, and each registry mirror, plus soft hostname-level
`topologySpreadConstraints`. Disable via
`packageMirror.podDisruptionBudget.enabled` and
`packageMirror.topologySpread.enabled`.

The main Deployment hard-avoids nodes running git-cache pods, while git-cache
soft-avoids the main Deployment and other git-cache replicas — disk I/O
isolation in the normal case without permanent Pending during node shortage.

## Components and ports

| Cache | Component | Container port | Service | Service port | Default upstream |
|-------|-----------|----------------|---------|--------------|------------------|
| pip | [proxpi](https://github.com/EpicWink/proxpi) | 5000 | `pip` | 80 | `https://pypi.org/simple/` |
| npm | [verdaccio](https://verdaccio.org/) | 4873 | `npm` | 80 | `https://registry.npmjs.org/` |
| apt + yum | [apt-cacher-ng](https://www.unix-ag.uni-kl.de/~bloch/acng/) (self-built 3.7.5 image) | 3142 | `apt-yum` | 80 | `https://mirrors.edge.kernel.org` |
| apk | Same container as apt/yum | 3142 | `apk` | 80 | `https://dl-cdn.alpinelinux.org/alpine` |
| git | Self-built git-cache (`git clone --mirror` + `git-http-backend`) | 8080 | `git` | 80 | Any valid host (first URL segment) |
| Maven | [Reposilite](https://reposilite.com/) 3.6+ | 8081 | `maven` | 80 | `https://repo.maven.apache.org/maven2/` |
| registry | Docker Distribution pull-through cache | 5000 | `registry-<name>` | 80 | Configured in the `registries` section |
| metrics | Python exporter | 9090 | `metrics` | 80 | Local cache dirs and health checks |

apt, yum/dnf, and apk share one apt-cacher-ng container (port 3142): apk is
plain HTTP fetching of static files (`APKINDEX.tar.gz` + `.apk`), cached via
`Remap-alpine` and file-pattern extensions, no extra component needed.

git-cache is not a plain HTTP proxy. Git smart HTTP packs are generated by
`git-upload-pack`, so generic HTTP caches (nginx/squid/varnish) cannot cache
them effectively; the chart uses a small self-built image that maintains local
bare mirrors and serves clone/fetch with `git-http-backend`.

Git upstreams that resolve to loopback, link-local, private, multicast, or
reserved addresses are rejected by default. Set
`packageMirror.git.env.allowPrivateUpstreams=true` only when intentionally
mirroring trusted private Git servers and after restricting client namespaces.

> apt-cacher-ng uses a self-built image
> ([chart/images/apt-cacher-ng/Dockerfile](../chart/images/apt-cacher-ng/Dockerfile),
> Debian trixie + acng 3.7.5): the older `sameersbn/apt-cacher-ng:3.7.4`
> crashes under concurrency (`buffer overflow detected`, exit 139), causing
> sporadic apt timeouts.

> git-cache is also a self-built image
> ([chart/images/git-cache/Dockerfile](../chart/images/git-cache/Dockerfile),
> `python:3.12-alpine` + `git` + a lightweight Python server). Off-the-shelf
> nginx/squid/varnish images cannot maintain pull-through bare mirrors and are
> not drop-in replacements.

> Note: apt-cacher-ng internally uses `select(2)` / `fd_set`; do not blindly
> raise `nofile`. Kubernetes/containerd may default to `1048576`, letting the
> process obtain fds above `FD_SETSIZE(1024)` and crash with
> `bit out of range 0 - FD_SETSIZE on fd_set`. The image entrypoint applies
> `ulimit -n 1024` and the chart caps concurrency via `MaxConThreads: 96` /
> `MaxStandbyConThreads: 32` (active connection threads, not a 96-client
> limit). If acng rejects connections without crashing, raise
> `packageMirror.aptYum.env.maxConThreads` gradually; never set
> `packageMirror.aptYum.env.nofileLimit` above 1024 unless acng no longer uses
> `select(2)`.

## Component choices

- pip → proxpi: proxies the PyPI Simple API and caches package files; lightest
  deployment.
- npm → verdaccio: transparent uplink proxy cache, anonymous read-only,
  publishing disabled, zero extra dependencies.
- apt/yum → apt-cacher-ng: native Debian/Ubuntu and RPM (CentOS/EPEL/Fedora)
  support; one instance serves both apt and yum/dnf.
- git → self-built git-cache: generic HTTP caches cannot cache smart HTTP
  packs; local bare mirrors + `git-http-backend` are required.
- Maven → Reposilite: unlike the file caches above, Maven has real repository
  semantics — mutable `maven-metadata.xml`, negative caching for missing
  artifacts, and checksum files. A generic HTTP cache mishandles these (stale
  metadata resolves versions that no longer exist), so a repository manager is
  required. Reposilite is chosen over Nexus because it is self-contained (no
  external database; Nexus disallows containerised embedded-H2 deployments and
  needs ~8 GB RAM), starts fast, and documents the Maven Central 429 case
  directly.
- registry → Docker Distribution: pull-through cache for BuildKit `FROM`
  pulls.

## Deployment

For a small evaluation, install package-mirror as its own Helm release with the Quickstart values. Follow the [two-release guide](buildctl-batch.md#two-helm-releases) to connect a BuildKit release to the registry caches.

The apt-cacher-ng and git-cache images are published by the repository release
workflow. Verify both tags before installation:

```bash
docker manifest inspect \
  ghcr.io/inclusionai/buildkit-service/apt-cacher-ng:latest >/dev/null
docker manifest inspect \
  ghcr.io/inclusionai/buildkit-service/git-cache:latest >/dev/null
```

For a fork or before its first release, build and push both images, then pass
their repositories to Helm:

```bash
HELPER_PREFIX='registry.example.com/myorg'
docker buildx build --platform linux/amd64 --push \
  -t "$HELPER_PREFIX/apt-cacher-ng:dev" chart/images/apt-cacher-ng
docker buildx build --platform linux/amd64 --push \
  -t "$HELPER_PREFIX/git-cache:dev" chart/images/git-cache
```

When using those fork images, append these flags to the Helm command below:

```bash
--set-string packageMirror.aptYum.image.repository="$HELPER_PREFIX/apt-cacher-ng" \
--set-string packageMirror.aptYum.image.tag=dev \
--set-string packageMirror.git.image.repository="$HELPER_PREFIX/git-cache" \
--set-string packageMirror.git.image.tag=dev
```

```bash
helm upgrade --install package-mirror ./chart \
  --namespace package-mirror \
  --create-namespace \
  --values ./chart/values-quickstart.yaml \
  --values ./chart/values-separate-workers.yaml \
  --set buildkit.enabled=false \
  --set packageMirror.enabled=true \
  --set packageMirror.namespaceOverride=package-mirror
```

The chart defaults use 20 main replicas, while the quickstart profile overrides
the main, git, and registry workloads to one replica each. Both profiles use
node-local `emptyDir` caches, no dedicated-node affinity, and no PVC. The
quickstart profile additionally tightens cache and API limits. Configure
autoscaling, node-pool scheduling, and persistence explicitly for production.

### Main Deployment autoscaling and repair

Autoscaling is available only for the main `package-mirror` Deployment, which contains the pip, npm, and apt-yum/apk backends plus their metrics and cache-GC sidecars. Size the standalone Git and Maven Deployments and the registry StatefulSets separately. Enable the HPA for the main Deployment in a production values file.

```yaml
packageMirror:
  autoscaling:
    enabled: true
    minReplicas: 20
    maxReplicas: 40
```

The default HPA uses `autoscaling/v2` container resource metrics. Kubernetes
calculates all six recommendations and uses the largest desired replica count:

| Container | CPU target | Memory target | Request / limit |
|-----------|------------|---------------|-----------------|
| pip | 65% of request | `1536Mi` | `1 CPU` / `2Gi` |
| npm | 65% of request | `6Gi` | `3 CPU` / `8Gi` |
| apt-yum | 65% of request | `3Gi` | `3 CPU` / `4Gi` |

Memory uses absolute `AverageValue` targets so pressure in one backend is not
diluted by the other containers. The targets are 75% of their memory limits,
leaving headroom before OOM. Scale-up can add the larger of 100% or four Pods
per minute. Scale-down waits for a 30-minute stable window and then removes at
most 25% every five minutes, limiting cold-cache churn. The cluster must expose
CPU and memory through the Resource Metrics API (normally Metrics Server or the
managed-cluster equivalent); otherwise the HPA reports unknown metrics and does
not scale.

All backend `resources.requests`, `resources.limits`, and
`autoscaling.metrics.<backend>` values are configurable in an environment
values file. HPA memory targets are independent Kubernetes quantities rather
than a calculated percentage: when changing a backend memory limit, update its
`averageValue` at the same time and normally keep it around 70–75% of the new
limit.

The main Pod has explicit requests equal to limits for pip, npm, apt-yum,
metrics, and cache-GC. Its default scheduling footprint is approximately
`7.35 CPU`, `14.375Gi` memory, and `272Gi` ephemeral storage per Pod. This gives
the scheduler, HPA, and node autoscaler one consistent capacity model and makes
the default main Pod `Guaranteed` QoS. Quickstart overrides the three backend
requests and limits together to keep its smaller profile valid.

Self-repair remains Kubernetes-native: readiness removes an unhealthy backend
Pod from all four main Services, liveness restarts a stuck container, and the
Deployment replaces a failed Pod. Startup probes on pip, npm, and apt-yum allow
up to five minutes for cache checks or initialization before liveness begins;
this prevents slow startup from entering a restart loop. OOM-killed containers
are restarted by kubelet, while the memory HPA is intended to add capacity
before the limit is reached. Enable the existing PDB and topology spread
settings separately when the cluster has enough failure-domain capacity.

Node autoscaling is configured on the cluster or cloud node pool, not by this
chart. The Pod-side inputs are included: concrete resource requests and the
main-only `cluster-autoscaler.kubernetes.io/safe-to-evict: "true"` annotation.
If the main workload uses a dedicated autoscaled pool, select and tolerate it
without moving git or registry Pods:

```yaml
packageMirror:
  deployment:
    nodeSelector:
      workload: package-mirror
    tolerations:
      - key: workload
        operator: Equal
        value: package-mirror
        effect: NoSchedule
```

The HPA creates additional Pods; Pending Pods with satisfiable scheduling
constraints are then the signal for the cluster autoscaler to add nodes. The
node pool must have enough CPU, memory, and especially local ephemeral storage
for the per-Pod footprint, its labels and taints must match the values above,
and its configured maximum must accommodate 40 main Pods. The four main
Services retain `ClientIP` affinity with a 900-second timeout to improve cache
locality while allowing clients to move away from replaced or scaled-down Pods.

`packageMirror.pip.env.cacheSize` takes an integer byte count. The chart sets 16 GiB and the Quickstart profile sets 1 GiB. Keep this setting below the corresponding `cache-pip` emptyDir limit to leave room for proxpi's asynchronous eviction.

For a small single-replica installation, one RWO PVC can persist the main
pip/npm/apt caches and an embedded git cache. Disable standalone git so every
container using the global claim stays in the same Pod:

```bash
helm upgrade --install package-mirror ./chart \
  --namespace package-mirror \
  --create-namespace \
  --values ./chart/values-quickstart.yaml \
  --values ./chart/values-separate-workers.yaml \
  --set buildkit.enabled=false \
  --set packageMirror.enabled=true \
  --set packageMirror.persistence.enabled=true \
  --set packageMirror.git.standalone=false \
  --set packageMirror.persistence.storageClassName=your-storage-class
```

Or reuse an existing PVC:

```bash
helm upgrade --install package-mirror ./chart \
  --namespace package-mirror \
  --create-namespace \
  --values ./chart/values-quickstart.yaml \
  --values ./chart/values-separate-workers.yaml \
  --set buildkit.enabled=false \
  --set packageMirror.enabled=true \
  --set packageMirror.persistence.enabled=true \
  --set packageMirror.git.standalone=false \
  --set packageMirror.persistence.existingClaim=your-existing-pvc
```

For multiple main replicas, use an RWX claim that supports concurrent access,
or keep their caches on independent emptyDirs. Configure standalone git
persistence separately through `packageMirror.git.persistence.*`.

`pod has unbound immediate PersistentVolumeClaims` usually means there is no
default StorageClass, the StorageClass cannot bind for the node pool, or the
default StorageClass is immediate-binding. Start with the default emptyDir; if
you need persistence, prefer a WaitForFirstConsumer StorageClass or bind to a
pre-created PVC.

Registry persistence is intentionally per replica. Enabling it creates a
StatefulSet `volumeClaimTemplate`, so each mirror Pod receives an independent
RWO claim. This avoids requiring RWX storage, but caches are partitioned across
replicas. Size and scale them by disk/network throughput and expected hit rate:

```bash
kubectl get sc

helm upgrade --install package-mirror ./chart \
  --namespace package-mirror \
  --create-namespace \
  --values ./chart/values-quickstart.yaml \
  --values ./chart/values-separate-workers.yaml \
  --set buildkit.enabled=false \
  --set packageMirror.enabled=true \
  --set packageMirror.registry.persistence.enabled=true \
  --set packageMirror.registry.persistence.storageClassName=your-storage-class \
  --set packageMirror.registry.persistence.size=100Gi
```

Registry `volumeClaimTemplates` do not support `existingClaim`. The git cache
does support an existing RWX claim through
`packageMirror.git.persistence.existingClaim`; use it only when the selected
filesystem supports safe concurrent access from all git-cache replicas.

After changing Registry proxy credentials in an existing Secret, increment
`packageMirror.registry.configRevision` to roll the mirror Pods without exposing
a credential-derived checksum in Deployment metadata.

The global `packageMirror.persistence.enabled=true` remains supported (one
shared PVC with subPaths for pip, npm, and apt-yum; embedded git also uses it
when standalone mode is disabled). Per-backend `registry.persistence` and
`git.persistence` are recommended for production. Set global persistence to
false to keep pip/npm/apt-yum on independent local emptyDirs.

The chart sets the Registry StatefulSet claim retention policy to `Delete` for both deletion and scale-down. After a completed scale-down, scaling an ordinal back up creates a new cache claim and warms it from the upstream. Whether the old backing volume is deleted depends on the StorageClass reclaim policy. Inspect the claims and StorageClass before removing a StatefulSet or reducing its replica count.

```bash
kubectl -n package-mirror get pvc
kubectl get storageclass
```

## Cache directories and disk isolation

The following limits apply to node-local cache volumes. The chart defaults come from [`chart/values.yaml`](../chart/values.yaml), and the smaller evaluation limits come from [`chart/values-quickstart.yaml`](../chart/values-quickstart.yaml).

| Backend | Path | emptyDir volume | Chart `sizeLimit` | Quickstart `sizeLimit` |
|---------|------|-----------------|-------------------|------------------------|
| pip | `/var/cache/proxpi` | `cache-pip` | `30Gi` | `2Gi` |
| npm | `/verdaccio/storage` | `cache-npm` | `80Gi` | `2Gi` |
| apt/yum/apk | `/var/cache/apt-cacher-ng` | `cache-apt-yum` | `160Gi` | `2Gi` |
| git | `/var/cache/git-mirror` | `cache-git` | `200Gi` | `2Gi` |
| Maven | `/app/data` | `cache-maven` | `100Gi` | `10Gi` |
| registry (per mirror) | `/var/lib/registry` | `cache-registry-<name>` | `10Gi` | `2Gi` |

With `packageMirror.persistence.enabled=false`, pip/npm/apt-yum use independent
emptyDirs on the node's local disk. Registry uses emptyDir only when
`packageMirror.registry.persistence.enabled=false`; otherwise it uses its
per-replica claim. The node-local paths are
(`/var/lib/kubelet/pods/<pod-uid>/volumes/kubernetes.io~empty-dir/<volume>`).
Note that `/var`, kubelet, and containerd typically share one node disk, so
package-mirror caches, container writable layers, and image layers compete for
the same device.

Impact of a full disk / reached quota:

- **pip/proxpi**: `PROXPI_CACHE_SIZE` bounds proxpi's own file cache; if the
  emptyDir or node disk fills up, new cache writes fail and requests degrade to
  pass-through or 5xx. Existing cached content usually stays readable.
- **npm/verdaccio**: tarball/metadata writes fail once `/verdaccio/storage` is
  full; npm installs may 5xx and verdaccio can go not-ready under error/memory
  pressure.
- **apt/yum/apk (apt-cacher-ng)**: a full cache disk causes
  `Cannot create cache files`, partial files, `File has unexpected size`, and
  metadata failures — the failure mode most likely to break clients. Keep the
  sizeLimit and client retries.
- **git-cache** starts LRU eviction at `maxDiskBytes` (120 GiB with chart defaults, 1 GiB with Quickstart). If the disk fills, new mirror creation and refreshes can fail while existing bare mirrors stay readable. Clients can fall back to the upstream.
- **Maven/Reposilite**: the cache has no size-based eviction of its own. Do NOT
  point the generic `cache-gc` janitor at `/app/data` — it holds Reposilite's
  repository layout and settings database, not plain files, so deleting
  underneath it corrupts the instance. Size `packageMirror.maven.persistence.size`
  and alert on usage. The `packageMirror.maven.env.quota` setting is available
  but its behaviour when reached (reject writes vs evict) has not been verified
  here, so treat the volume, not the quota, as the real bound.
- **Docker Distribution** expires cached content through its native proxy TTL scheduler. A full cache volume can cause failed cache writes, and failed pulls can fall back to the next mirror or origin. Deleting files directly under a live `/var/lib/registry` desynchronizes Distribution metadata and blobs.
- **Node-level disk pressure**: even with per-emptyDir sizeLimits, the sum of
  pods, image layers, and containerd snapshots can fill `/var` and trigger
  DiskPressure evictions for the whole node.
- **Quota rule**: an emptyDir sizeLimit should be ≤ the container's
  `ephemeral-storage` limit, or container-level eviction fires first. The chart
  keeps them aligned.

## Client access

Per-backend Services (namespace `package-mirror`):

- pip: `pip.package-mirror.svc.cluster.local`
- npm: `npm.package-mirror.svc.cluster.local`
- apt/yum: `apt-yum.package-mirror.svc.cluster.local`
- apk: `apk.package-mirror.svc.cluster.local`
- git: `git.package-mirror.svc.cluster.local`
- Maven: `maven.package-mirror.svc.cluster.local` (`/releases/`)
- metrics: `metrics.package-mirror.svc.cluster.local` (`/metrics`)

All on port 80.

## Configuration overrides

- pip upstream: `--set packageMirror.pip.env.indexUrl=https://pypi.org/simple/`
- npm upstream: `--set packageMirror.npm.env.upstreamUrl=https://registry.npmjs.org/`
- apt upstream: `--set packageMirror.aptYum.env.aptMirror=https://mirrors.edge.kernel.org` (also review `--set packageMirror.aptYum.env.debianSecurityMirror=https://deb.debian.org/debian-security` when pointing `aptMirror` at a regional or private mirror)
- yum upstream: `--set packageMirror.aptYum.env.centosMirror=...` / `--set packageMirror.aptYum.env.epelMirror=...` / `--set packageMirror.aptYum.env.fedoraMirror=...`
- apk upstream: `--set packageMirror.aptYum.env.alpineMirror=https://dl-cdn.alpinelinux.org/alpine`
- apt/yum/apk extra routes & aliases: `packageMirror.aptYum.extraRoutes` (add e.g. `ubuntu-ports`, Rocky, AlmaLinux, CentOS Stream, or private repos) and `packageMirror.aptYum.extraAliases` (map legacy domestic/corporate mirrors such as `mirrors.aliyun.com/ubuntu` onto existing routes so existing base images hit cache instead of `403`)
- apt/yum/apk upstream redirects: `--set packageMirror.aptYum.env.redirMax=0` (default `0` disables server-side redirect following; raise only for trusted internal CDN/OSS mirrors)
- apt/yum/apk custom CA bundle: `--set packageMirror.aptYum.caCertificatesConfigMap=<configmap-with-crt-files>` (or `packageMirror.aptYum.extraVolumes` / `extraVolumeMounts`)
- apt/yum/apk NetworkPolicy: `packageMirror.aptYum.networkPolicy.enabled=true` (default; set `false` as a zero-restart emergency escape hatch), `packageMirror.aptYum.networkPolicy.allowNoClients=false`, `packageMirror.aptYum.trustedSetupClients`
- git refresh TTL: `--set packageMirror.git.env.cacheTtlSeconds=300`
- git max active requests per pod: `--set packageMirror.git.env.maxActiveRequests=8`
- git busy-wait timeout: `--set packageMirror.git.env.busyTimeoutSeconds=30`
- git upstream command timeout: `--set packageMirror.git.env.gitTimeoutSeconds=7200` (first-time mirror clones of huge repos can exceed 30 minutes)
- git max concurrent first-time clones: `--set packageMirror.git.env.maxConcurrentClones=2`
- git GC high-water: `--set packageMirror.git.env.maxDiskBytes=128849018880` (default 120Gi; LRU-evicts down to 80%, keep headroom below the emptyDir `gitSizeLimit`)
- registry mirror upstreams/auth: edit the top-level `registries` section of `chart/values.yaml`
- registry pull-through TTL: `--set packageMirror.registry.env.ttl=1h`
- Maven upstream: `--set packageMirror.maven.upstreamUrl=https://repo.maven.apache.org/maven2/`
- Maven metadata TTL (seconds, 300–3600 recommended): `--set packageMirror.maven.metadataMaxAge=600`
- Maven resolution cache entries (0 disables, 2048+ for a broad upstream): `--set packageMirror.maven.resolutionCacheMaxEntries=2048`
- Maven JVM heap: `--set-string packageMirror.maven.env.javaOpts='-Xms512m -Xmx1g'`
- Maven cache volume (persistence is off by default, matching the other backends): `--set packageMirror.maven.persistence.enabled=true --set packageMirror.maven.persistence.size=200Gi`
- Maven update strategy (defaults to `Recreate` when persistence is on, because a ReadWriteOnce volume cannot attach to a replacement Pod while the outgoing one holds it; override explicitly for a ReadWriteMany claim): `--set packageMirror.maven.strategy.type=RollingUpdate`
- Maven storage quota (`90%`, `500MB`, ...; empty = whole volume): `--set-string packageMirror.maven.env.quota=80Gi`
- Maven backend off: `--set packageMirror.maven.enabled=false`
- PDB: `--set packageMirror.podDisruptionBudget.enabled=true --set packageMirror.podDisruptionBudget.maxUnavailable=1`
- Topology spread: `--set packageMirror.topologySpread.enabled=true --set packageMirror.topologySpread.whenUnsatisfiable=ScheduleAnyway`

Full verdaccio, apt-cacher-ng, and registry configs are rendered by the chart
into ConfigMaps and mounted read-only.

## Operational constraints

- Scale each backend based on measured CPU, memory, disk, and upstream latency.
  Replicas do not share warm caches;
  `sessionAffinity: ClientIP` keeps a client on one replica to avoid
  cross-replica cache inconsistency.
- pip/proxpi runs a single gunicorn worker with 8 threads. Slow upstream reads can saturate the threads and briefly time out `/health`. Liveness tolerates about five minutes of consecutive failures, and readiness stays sensitive. Scale threads within the worker because proxpi keeps its index and file bookkeeping in-process.
- apt/yum/apk clients use plain HTTP to `apt-yum` / `apk`, while `apt-cacher-ng 3.7.5` fetches from managed HTTP or HTTPS `Remap-*` upstreams (verifying TLS certificates and DNS names via `/etc/ssl/certs`) and caches the downloaded packages. Client HTTPS `CONNECT` tunnels (`PassThroughPattern: ^$`) and unmapped domains (`ForceManaged: 1`) are rejected with `403`.
- apt clients should use **proxy mode** (real sources + proxy config). Combining
  rewritten sources with a proxy produces self-referential requests, which are
  rejected with `403` under `ForceManaged: 1` (and previously caused `500`).
- Management actions on `/acng-report.html` (`?doExpire`, `?doImport`,
  `?doDelete`, `?doCount`, etc.) are locked behind a per-Pod random `AdminAuth`
  token generated at container startup (returning `401`), while plain
  `GET /acng-report.html` continues to return `200` for kubelet probes and the
  metrics exporter.
- Managed cache files live under `/var/cache/apt-cacher-ng/managed` on per-Pod
  `emptyDir` volumes and under a route-hashed subdirectory
  `/var/cache/apt-cacher-ng/managed-<sha256>` when
  `packageMirror.persistence.enabled=true` (avoiding cross-generation startup
  deletion races on shared PVCs while isolating revoked routes or changed
  origins immediately). Legacy unmanaged host-keyed cache directories at
  `/var/cache/apt-cacher-ng/<host>` are unreachable (`403`) and reclaimed by
  `cache-gc.py` while active `managed` / `managed-<sha256>` roots are protected
  in code even when upgrading with legacy values.
- The chart also disables caching of index metadata (`InRelease` / `Release` /
  `Release.gpg` / `dists/*/(Packages|Sources|Contents|Translation-*)` /
  `repodata/*` / `APKINDEX.tar.gz`) to avoid stale-metadata races that surface
  as signature/hash/candidate/HTTP 503/truncated-transfer errors; large package
  files (`.deb` / `.rpm` / `.apk`) are still cached.
- acng `nofile` is capped at 1024 by the image entrypoint, paired with
  `MaxConThreads: 96`. Do not raise nofile; if connections are rejected while
  the process is stable, raise `aptYum.env.maxConThreads` gradually.
- git-cache accepts any valid host
  (`http://git.package-mirror.svc.cluster.local/<host>/<owner>/<repo>.git`). It
  validates host and repo path against traversal, but it can reach arbitrary
  external Git hosts — restrict egress via cluster network policy in
  production.
- For large Git repositories, tune `packageMirror.git.env.maxActiveRequests` and `maxConcurrentClones` together with the memory limit and cache capacity. The Quickstart profile lowers both concurrency limits for small clusters.
- For private package publishing, per-team indexes, or auth, switch pip to
  devpi or enable verdaccio authentication/publishing separately.
- Maven replicas also do not share a warm cache (each owns its `/app/data`), so
  keep one replica unless the volume is genuinely shareable. The default
  `store: true` is what makes the cache effective — with it off, Reposilite
  proxies every request straight through to Maven Central and the 429 traffic is
  unchanged. `metadataMaxAge` must likewise stay bounded: `0` refetches
  `maven-metadata.xml` on every request.
- The Maven shared configuration is mounted with `subPath`, so editing the
  ConfigMap alone does not reach a running container. The Pod template carries a
  `checksum/config` annotation, and changing any repository setting
  (`upstreamUrl`, `metadataMaxAge`, `store`, `repositoryId`, ...) rolls the Pod.
  A `helm upgrade` that changes only such a value therefore restarts this
  backend; expect a brief window where it is unavailable while Reposilite
  reinitializes.

## Smooth migration & hardening notes

- **No image rebuild required**: the single `apt-yum` container runs directly on
  the existing published `ghcr.io/inclusionai/buildkit-service/apt-cacher-ng:latest`
  (or any private `3.7.5` tag) by projecting `/etc/package-mirror/acng/managed.conf`
  read-only and starting `/usr/sbin/apt-cacher-ng -c /etc/package-mirror/acng`
  directly. Optional `packageMirror.aptYum.image.digest` pins exact manifest bytes.
- **Preserving existing base images**: if older Dockerfiles point at domestic or
  corporate mirrors (e.g. `mirrors.aliyun.com/ubuntu`), attach them under
  `packageMirror.aptYum.extraAliases` before enforcing client proxy updates so
  those requests hit the managed cache instead of `403`. Use
  `packageMirror.aptYum.extraRoutes` for additional distributions (`ubuntu-ports`,
  Rocky, AlmaLinux, CentOS Stream) or internal repositories.
- **Overriding `aptMirror`**: `debianSecurityMirror` defaults to
  `https://deb.debian.org/debian-security` independently of `aptMirror`. If you
  override `aptMirror` for an air-gapped or regional mirror, set
  `debianSecurityMirror` to the matching security mirror as well.
- **Split-release NetworkPolicy & escape hatch**: mirror-only installs
  (`buildkit.enabled=false`) must pass `-f ./chart/values-separate-workers.yaml`
  (adjusted to your worker release namespace and Pod labels) or set
  `packageMirror.aptYum.trustedSetupClients`. During an unexpected CNI SNAT
  incident, `--set packageMirror.aptYum.networkPolicy.enabled=false` immediately
  removes `package-mirror-apt-ingress` (and restores `podSelector: {}` on
  `package-mirror-ingress` when `packageMirror.networkPolicy.enabled=true`) with
  zero Pod restarts.

## Isolated package mirror regression

With Helm and the repository Python dependencies, run
`uv run --locked python chart/test-package-mirror-remap.py --render-only` for
offline Helm rendering, `cache-gc.py`, NetworkPolicy, route validation, and
`apt-proxy-detect` verification. With Docker available, run
`uv run --locked python chart/test-package-mirror-remap.py` (optionally with
`--helper-image REPO:TAG --client-image REF`) to run the full single-container
`apt-cacher-ng` loopback regression suite covering all seven routes, HTTP
aliases, RPM caret spellings, Keep-Alive/Range/If-Modified-Since, HTTPS CA/SNI
verification, CONNECT/unmapped/legacy-cache/traversal/redirect rejections, and
`AdminAuth` lock-down on `/acng-report.html`.
