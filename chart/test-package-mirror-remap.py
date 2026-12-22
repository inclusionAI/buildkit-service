#!/usr/bin/env python3
"""Exercise the single-container managed apt-cacher-ng chart and loopback fixtures."""
import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import re
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import uuid
from urllib.parse import unquote

CHART = Path(__file__).resolve().parent
ACNG = Path('/etc/package-mirror/acng')
CA_CUSTOM_MOUNT = '/usr/local/share/ca-certificates/custom'
ORIGIN = 'http://127.0.0.2'
ORIGIN2 = 'http://127.0.0.4'
DENIED = '127.0.0.3'
LEGACY_GC_EXCLUDE_REGEX = r'(^|/)(htpasswd|apt-cacher\.log)$|(^|/)uploads($|/)'


def raw_http(method, target, host='127.0.0.1:3142', extra_headers=None, body=b'', timeout=5):
    """Send an exact raw HTTP/1.1 request without client-side URL normalization.

    Distinguishes genuine EOF/active disconnect (returns status=None) from a
    socket timeout (raises TimeoutError so hanging requests never pass).
    """
    s = socket.create_connection(('127.0.0.1', 3142), timeout=timeout)
    s.settimeout(timeout)
    try:
        lines = [f'{method} {target} HTTP/1.1', f'Host: {host}', 'Connection: close']
        if extra_headers:
            for k, v in extra_headers:
                lines.append(f'{k}: {v}')
        if body:
            lines.append(f'Content-Length: {len(body)}')
        req = ('\r\n'.join(lines) + '\r\n\r\n').encode('latin1') + body
        s.sendall(req)
        chunks = []
        while True:
            try:
                data = s.recv(65536)
            except socket.timeout as exc:
                raise TimeoutError(f'{method} {target} timed out after {timeout}s') from exc
            if not data:
                break
            chunks.append(data)
        raw = b''.join(chunks)
    finally:
        s.close()

    if not raw:
        return None, {}, b''
    sep = raw.find(b'\r\n\r\n')
    if sep == -1:
        return None, {}, raw
    head = raw[:sep].decode('latin1', 'replace')
    resp_body = raw[sep + 4:]
    head_lines = head.split('\r\n')
    parts = head_lines[0].split(' ', 2)
    status = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else None
    headers = {}
    for line in head_lines[1:]:
        if ':' in line:
            k, v = line.split(':', 1)
            headers.setdefault(k.strip().lower(), []).append(v.strip())
    return status, headers, resp_body


def check_split_releases(chart):
    import yaml

    def render(release, *args):
        raw = subprocess.check_output(['helm', 'template', release, str(chart), '--namespace', release,
                                       '-f', str(chart / 'values-quickstart.yaml'), *args])
        return [obj for obj in yaml.safe_load_all(raw) if obj]

    workers = render('buildkit-service', '--set', 'packageMirror.enabled=false,buildctlDaemon.auth.token=fixture')
    mirror = render('package-mirror', '--set', 'buildkit.enabled=false',
                    '-f', str(chart / 'values-separate-workers.yaml'))
    policy = next(o['spec'] for o in mirror if o['kind'] == 'NetworkPolicy'
                  and o['metadata']['name'] == 'package-mirror-apt-ingress')
    peer, = next(rule['from'] for rule in policy['ingress'] if {'port': 'apt'} in rule['ports'])
    namespace = peer['namespaceSelector']['matchLabels']
    labels = peer['podSelector']['matchLabels']
    assert set(labels) == {'app.kubernetes.io/' + key for key in ('instance', 'name', 'component')}
    matches = [dep['metadata']['name'] for dep in workers if dep['kind'] == 'Deployment'
               and namespace == {'kubernetes.io/metadata.name': dep['metadata']['namespace']}
               and dep['spec']['template']['metadata']['labels'].items() >= labels.items()]
    assert matches == ['buildkit-service'], matches

    # Mirror-only without trustedSetupClients must fail fast unless allowNoClients=true or networkPolicy.enabled=false.
    rejected = subprocess.run(
        ['helm', 'template', 'package-mirror', str(chart), '--set', 'buildkit.enabled=false'],
        capture_output=True, text=True,
    )
    assert rejected.returncode != 0 and 'values-separate-workers.yaml' in rejected.stderr, rejected.stderr

    # String values for boolean switches must fail rather than being treated as truthy strings.
    for flag, expected_msg in [
        ('packageMirror.aptYum.networkPolicy.allowNoClients=false', 'allowNoClients must be a boolean'),
        ('packageMirror.aptYum.networkPolicy.allowNoClients=true', 'allowNoClients must be a boolean'),
        ('packageMirror.aptYum.networkPolicy.enabled=false', 'enabled must be a boolean'),
        ('packageMirror.aptYum.networkPolicy.enabled=true', 'enabled must be a boolean'),
    ]:
        bad = subprocess.run(
            ['helm', 'template', 'package-mirror', str(chart), '--set', 'buildkit.enabled=false',
             '--set-string', flag],
            capture_output=True, text=True,
        )
        assert bad.returncode != 0 and expected_msg in bad.stderr, (flag, bad.stderr)

    # Explicit boolean allowNoClients=true renders fail-closed policy omitting the APT ingress rule.
    locked = list(yaml.safe_load_all(subprocess.check_output([
        'helm', 'template', 'fixture', str(chart), '--show-only', 'templates/package-mirror-networkpolicy.yaml',
        '--set', 'buildkit.enabled=false,packageMirror.networkPolicy.enabled=true,packageMirror.aptYum.networkPolicy.allowNoClients=true',
    ])))
    broad, managed = locked
    assert broad['spec']['podSelector']['matchExpressions'] == [
        {'key': 'buildkit-service/managed-apt', 'operator': 'DoesNotExist'}]
    assert all({'port': 'apt'} not in r['ports'] and r['from'] for r in managed['spec']['ingress'])

    # Escape hatch: boolean aptYum.networkPolicy.enabled=false removes apt-ingress and restores podSelector: {} on legacy ingress.
    escaped = list(yaml.safe_load_all(subprocess.check_output([
        'helm', 'template', 'fixture', str(chart), '--show-only', 'templates/package-mirror-networkpolicy.yaml',
        '--set', 'buildkit.enabled=false,packageMirror.networkPolicy.enabled=true,packageMirror.aptYum.networkPolicy.enabled=false',
    ])))
    assert len(escaped) == 1
    assert escaped[0]['metadata']['name'] == 'package-mirror-ingress'
    assert escaped[0]['spec']['podSelector'] == {}
    print('PASS split release selector, strict boolean validation, fail-fast guard and escape hatch', flush=True)


def check_cache_gc(manifests, expected_cache_dir_pattern):
    configmap = next(o for o in manifests if o and o['kind'] == 'ConfigMap' and o['metadata']['name'] == 'package-mirror')
    deployment = next(o for o in manifests if o and o['kind'] == 'Deployment' and o['metadata']['name'] == 'package-mirror')
    gc_container = next(c for c in deployment['spec']['template']['spec']['containers'] if c['name'] == 'cache-gc')
    rendered_exclude_regex = next(e['value'] for e in gc_container['env'] if e['name'] == 'CACHE_GC_EXCLUDE_REGEX')
    acng_conf = configmap['data']['acng-package-mirror.conf']
    match = re.search(r'^CacheDir:\s*/var/cache/apt-cacher-ng/(' + expected_cache_dir_pattern + r')$', acng_conf, re.MULTILINE)
    assert match, f'expected CacheDir matching {expected_cache_dir_pattern} in:\n{acng_conf}'
    managed_dir_name = match.group(1)

    gc_source = configmap['data']['cache-gc.py']
    now = time.time()
    old_ts = now - 600

    # Verify BOTH the current values excludeRegex AND the unmodified legacy
    # excludeRegex from older values.yaml: active root MUST survive in both.
    for label, exclude_regex in (
        ('current-values-regex', rendered_exclude_regex),
        ('legacy-8706fac4-regex', LEGACY_GC_EXCLUDE_REGEX),
    ):
        saved_env = {k: os.environ.get(k) for k in ('CACHE_GC_EXCLUDE_REGEX', 'CACHE_GC_MIN_AGE_SECONDS')}
        try:
            os.environ['CACHE_GC_EXCLUDE_REGEX'] = exclude_regex
            os.environ['CACHE_GC_MIN_AGE_SECONDS'] = '300'
            ns = {'__name__': 'cache_gc_test'}
            exec(compile(gc_source, 'cache-gc.py', 'exec'), ns)
        finally:
            for k, v in saved_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

        # Scenario 1: all files inside managed root are old and evicted; root survives.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            managed_root = root / managed_dir_name
            old_a = managed_root / 'debian/pool/old-a.deb'
            old_b = managed_root / 'debian/pool/old-b.deb'
            legacy = root / 'legacy.invalid/old.deb'
            log_file = root / 'apt-cacher.log'
            for p, size in ((old_a, 2000), (old_b, 2000), (legacy, 1500), (log_file, 500)):
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(b'x' * size)
                os.utime(p, (old_ts, old_ts))
            ns['gc_target']('apt-yum', str(root), 1000, 0.0)
            assert managed_root.is_dir(), f'{label}: empty {managed_dir_name} CacheDir was removed by cache-gc'
            assert not old_a.exists() and not old_b.exists(), f'{label}: old files inside {managed_dir_name} were not evicted'
            assert not legacy.exists() and not (root / 'legacy.invalid').exists(), f'{label}: legacy dir was not cleaned up'
            assert not (managed_root / 'debian').exists(), f'{label}: empty child dir inside {managed_dir_name} was not cleaned up'
            assert log_file.is_file(), f'{label}: apt-cacher.log was unexpectedly deleted'

        # Scenario 2: mixed old and fresh files inside and outside managed root.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            managed_root = root / managed_dir_name
            old_managed_1 = managed_root / 'ubuntu/pool/old-1.deb'
            old_managed_2 = managed_root / 'ubuntu/pool/old-2.deb'
            fresh_managed = managed_root / 'ubuntu/pool/fresh.deb'
            old_legacy = root / 'legacy.invalid/old-0.deb'
            for p, size, ts in (
                (old_legacy, 1000, now - 1200),
                (old_managed_1, 2000, now - 900),
                (old_managed_2, 2000, now - 600),
                (fresh_managed, 500, now),
            ):
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(b'y' * size)
                os.utime(p, (ts, ts))
            ns['gc_target']('apt-yum', str(root), 4000, 0.5)
            assert managed_root.is_dir()
            assert not old_legacy.exists() and not (root / 'legacy.invalid').exists()
            assert not old_managed_1.exists() and not old_managed_2.exists()
            assert fresh_managed.is_file()
    print(f'PASS cache-gc evicts old files while preserving {managed_dir_name} under current and legacy values', flush=True)


def check_apt_proxy_detect(chart):
    doc = (chart.parent / 'docs/package-mirror.md').read_text()
    assert doc.count('Acquire::https::Proxy "DIRECT";') >= 2, 'missing Acquire::https::Proxy "DIRECT"; in docs/package-mirror.md'
    heredoc = re.search(
        r"cat > /usr/local/bin/apt-proxy-detect <<'EOF'\n(.*?)\nEOF",
        doc,
        re.DOTALL,
    )
    assert heredoc, 'missing apt-proxy-detect heredoc in docs/package-mirror.md'
    heredoc_script = heredoc.group(1).strip() + '\n'

    dockerfile_match = re.search(
        r"(printf '%s\\n' \\\n.*? > /usr/local/bin/apt-proxy-detect);",
        doc,
        re.DOTALL,
    )
    assert dockerfile_match, 'missing Dockerfile apt-proxy-detect snippet in docs/package-mirror.md'
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        generated = tmp_path / 'dockerfile-detect'
        snippet = dockerfile_match.group(1).replace('/usr/local/bin/apt-proxy-detect', str(generated))
        subprocess.run(
            ['/bin/sh', '-eu', '-c', f'AY=apt-yum.package-mirror.svc.cluster.local; {snippet}'],
            check=True,
        )
        dockerfile_script = generated.read_text()
        assert dockerfile_script == heredoc_script, 'Dockerfile and per-tool apt-proxy-detect snippets diverged'

        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(('127.0.0.1', 0))
        listener.listen(16)
        open_port = listener.getsockname()[1]

        closed_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        closed_sock.bind(('127.0.0.1', 0))
        closed_port = closed_sock.getsockname()[1]
        closed_sock.close()

        def write_variant(name, port):
            patched = heredoc_script.replace('H=apt-yum.package-mirror.svc.cluster.local', 'H=127.0.0.1')
            patched = patched.replace('/dev/tcp/$H/80', f'/dev/tcp/$H/{port}')
            assert patched != heredoc_script
            path = tmp_path / name
            path.write_text(patched)
            path.chmod(0o755)
            return path

        try:
            open_script = write_variant('detect-open.sh', open_port)
            closed_script = write_variant('detect-closed.sh', closed_port)

            def run_detect(script_path, uri=None, env=None):
                cmd = ['/bin/sh', str(script_path)]
                if uri is not None:
                    cmd.append(uri)
                return subprocess.check_output(cmd, text=True, env=env).strip()

            managed_uris = [
                'http://deb.debian.org/debian/dists/trixie/InRelease',
                'http://deb.debian.org:80/debian/pool/main/f/foo.deb',
                'http://deb.debian.org/debian',
                'http://security.debian.org/debian-security/dists/trixie-security/InRelease',
                'http://security.debian.org:80/debian-security/pool/updates/foo.deb',
                'http://deb.debian.org/debian-security/dists/trixie-security/InRelease',
                'http://deb.debian.org:80/debian-security/pool/foo.deb',
                'http://archive.ubuntu.com/ubuntu/dists/noble/InRelease',
                'http://archive.ubuntu.com:80/ubuntu/pool/main/f/foo.deb',
                'http://security.ubuntu.com/ubuntu/dists/noble-security/InRelease',
                'http://security.ubuntu.com:80/ubuntu/pool/main/f/foo.deb',
            ]
            for uri in managed_uris:
                assert run_detect(open_script, uri) == 'http://127.0.0.1', uri

            direct_uris = [
                'http://deb.debian.org/debian-other/InRelease',
                'http://deb.debian.org:8080/debian/InRelease',
                'http://download.docker.com/linux/debian/dists/bookworm/InRelease',
                'http://mirrors.tuna.tsinghua.edu.cn/debian/dists/trixie/InRelease',
                'https://deb.debian.org/debian/dists/trixie/InRelease',
                'https://download.docker.com/linux/ubuntu/dists/noble/InRelease',
                '',
            ]
            for uri in direct_uris:
                assert run_detect(open_script, uri) == 'DIRECT', uri
            assert run_detect(open_script) == 'DIRECT'
            assert run_detect(closed_script, managed_uris[0]) == 'DIRECT'
            assert run_detect(open_script, managed_uris[0], env={'PATH': '/nonexistent'}) == 'DIRECT'
        finally:
            listener.close()
    print('PASS documented apt-proxy-detect routes only managed HTTP aliases and falls back to DIRECT', flush=True)


def render_apt_config(chart, overrides):
    import yaml

    manifests = list(yaml.safe_load_all(subprocess.check_output(
        ['helm', 'template', 'fixture', str(chart), '-f', '-'],
        input=yaml.safe_dump(overrides).encode(),
    )))
    cm = next(o for o in manifests if o and o['kind'] == 'ConfigMap' and o['metadata']['name'] == 'package-mirror')
    dep = next(o for o in manifests if o and o['kind'] == 'Deployment' and o['metadata']['name'] == 'package-mirror')
    cache = next(c for c in dep['spec']['template']['spec']['containers'] if c['name'] == 'apt-yum')
    return manifests, cm, dep, cache


def prepare(dest, chart, image=None, ca_configmap='', persistence=False, extra_routes=None, apt_mirror=ORIGIN):
    import yaml

    values = {'aptMirror': apt_mirror, 'debianSecurityMirror': ORIGIN + '/debian-security'}
    for repo in ('centos', 'epel', 'fedora', 'alpine'):
        values[repo + 'Mirror'] = ORIGIN + '/' + repo
    apt_yum = {
        'env': values,
        'trustedSetupClients': [{'namespace': 'prep', 'podLabels': {'app': 'installer'}}],
    }
    if extra_routes:
        apt_yum['extraRoutes'] = extra_routes
    if ca_configmap:
        apt_yum['caCertificatesConfigMap'] = ca_configmap
    if image:
        values['centosMirror'] = 'https://localhost/centos'
        repository, tag = image.rsplit(':', 1)
        apt_yum['image'] = {
            'repository': repository,
            'tag': tag,
            'pullPolicy': 'Never',
        }
    overrides = {
        'buildctlDaemon': {'auth': {'token': 'synthetic'}},
        'packageMirror': {
            'persistence': {'enabled': persistence},
            'git': {'standalone': not persistence},
            'aptYum': apt_yum,
        },
    }
    manifests, cm, dep_obj, cache = render_apt_config(chart, overrides)

    def obj(kind, name):
        return next(o for o in manifests if o and o['kind'] == kind and o['metadata']['name'] == name)

    dep = dep_obj['spec']['template']
    pod = dep['spec']
    containers = {c['name']: c for c in pod['containers']}
    assert 'apt-front' not in containers, 'Route A must remain single-container without apt-front'
    assert cache['command'][0:2] == ['/bin/sh', '-ec']
    cmd_script = cache['command'][2]
    # Validate rendered startup command with /bin/sh -n
    subprocess.run(['/bin/sh', '-n'], input=cmd_script, text=True, check=True)
    for expected_flag in (
        'RAW_AUTH=$(od -An -tx1 -N 24 /dev/urandom)',
        'HEX_AUTH=$(printf',
        '[ "${#HEX_AUTH}" -eq 48 ]',
        'PassThroughPattern=^$',
        'ForceManaged=1',
        'RedirMax=0',
        'ForwardBtsSoap=0',
        'AdminAuth=$ADMIN_AUTH',
        '/etc/package-mirror/acng',
    ):
        assert expected_flag in cmd_script, (expected_flag, cmd_script)
    assert 'rm -rf' not in cmd_script, 'startup script must not rm -rf across cache generations'
    if image:
        assert cache['image'] == image
    else:
        assert cache['image'] == 'ghcr.io/inclusionai/buildkit-service/apt-cacher-ng:latest'

    volumes = {v['name']: v for v in pod['volumes']}
    assert 'apt-front-tmp' not in volumes
    mount = next(m for m in cache['volumeMounts'] if m['mountPath'] == str(ACNG))
    assert mount['readOnly'] is True
    config = volumes[mount['name']]['configMap']
    assert config['items'] == [{'key': 'acng-package-mirror.conf', 'path': 'managed.conf'}]
    data = cm['data']
    assert 'apt-front.conf' not in data
    (dest / 'managed.conf').write_text(data['acng-package-mirror.conf'])

    if persistence or extra_routes or ca_configmap:
        return cache

    port = cache['ports'][0]
    for service in ('apt-yum', 'apk'):
        route = obj('Service', service)['spec']['ports'][0]
        assert (route['port'], route['targetPort'], port['containerPort']) == (80, port['name'], 3142)
    for probe in ('livenessProbe', 'readinessProbe', 'startupProbe'):
        assert cache[probe]['httpGet']['path'] == '/acng-report.html'
        assert cache[probe]['httpGet']['port'] == port['name']

    check_split_releases(chart)
    check_cache_gc(manifests, r'managed')

    # Check persistence.enabled=true generational CacheDir hashing & cache-gc protection.
    pvc_overrides = {
        'buildctlDaemon': {'auth': {'token': 'synthetic'}},
        'packageMirror': {
            'persistence': {'enabled': True},
            'git': {'standalone': False},
        },
    }
    pvc_manifests, pvc_cm, _, pvc_cache = render_apt_config(chart, pvc_overrides)
    assert 'rm -rf' not in pvc_cache['command'][2]
    check_cache_gc(pvc_manifests, r'managed-[0-9a-f]{64}')
    pvc_dir_1 = re.search(r'^CacheDir:\s*(.+)$', pvc_cm['data']['acng-package-mirror.conf'], re.MULTILINE).group(1)
    pvc_overrides_2 = {
        'buildctlDaemon': {'auth': {'token': 'synthetic'}},
        'packageMirror': {
            'persistence': {'enabled': True},
            'git': {'standalone': False},
            'aptYum': {'env': {'aptMirror': 'https://mirror2.example.org'}},
        },
    }
    _, pvc_cm_2, _, _ = render_apt_config(chart, pvc_overrides_2)
    pvc_dir_2 = re.search(r'^CacheDir:\s*(.+)$', pvc_cm_2['data']['acng-package-mirror.conf'], re.MULTILINE).group(1)
    assert pvc_dir_1 != pvc_dir_2, (pvc_dir_1, pvc_dir_2)
    print('PASS persistence.enabled=true hashes CacheDir per route/origin generation without rm -rf', flush=True)

    # Check registry checksum/config only includes cache-gc.py when registry.gc.enabled=true.
    reg_default = obj('StatefulSet', 'package-mirror-registry-dockerhub')
    expected_dir_only = hashlib.sha256(data['dir-size-exporter.py'].encode()).hexdigest()
    assert reg_default['spec']['template']['metadata']['annotations']['checksum/config'] == expected_dir_only
    reg_gc_manifests, reg_gc_cm, _, _ = render_apt_config(chart, {
        'buildctlDaemon': {'auth': {'token': 'synthetic'}},
        'packageMirror': {'registry': {'gc': {'enabled': True}}},
    })
    reg_gc_sts = next(o for o in reg_gc_manifests if o and o['kind'] == 'StatefulSet'
                      and o['metadata']['name'] == 'package-mirror-registry-dockerhub')
    expected_both = hashlib.sha256(
        (reg_gc_cm['data']['dir-size-exporter.py'] + '\n---\n' + reg_gc_cm['data']['cache-gc.py']).encode()
    ).hexdigest()
    assert reg_gc_sts['spec']['template']['metadata']['annotations']['checksum/config'] == expected_both
    print('PASS registry checksum/config conditionally hashes cache-gc.py only when registry.gc.enabled=true', flush=True)

    check_apt_proxy_detect(chart)

    # Verify NetworkPolicy labels and build/setup/runtime admission.
    policy_obj = obj('NetworkPolicy', 'package-mirror-apt-ingress')
    policy_labels = policy_obj['metadata'].get('labels', {})
    for key in ('helm.sh/chart', 'app.kubernetes.io/name', 'app.kubernetes.io/instance', 'app.kubernetes.io/managed-by'):
        assert policy_labels.get(key), f'missing standard label {key} on package-mirror-apt-ingress'
    policy = policy_obj['spec']
    assert dep['metadata']['labels'].items() >= policy['podSelector']['matchLabels'].items()
    peers, = [r['from'] for r in policy['ingress'] if {'port': port['name']} in r['ports']]
    worker = next(o for o in manifests if o and o['kind'] == 'Deployment' and
                  o['metadata'].get('labels', {}).get('app.kubernetes.io/component') == 'buildkitd')

    def admitted(namespace, labels):
        return any(p['namespaceSelector']['matchLabels']['kubernetes.io/metadata.name'] == namespace
                   and labels.items() >= p['podSelector']['matchLabels'].items() for p in peers)

    assert admitted(worker['metadata']['namespace'], worker['spec']['template']['metadata']['labels'])
    assert admitted('prep', {'app': 'installer'})
    assert not admitted('prep', {'app': 'runtime'})
    assert not admitted('runtime', {'app': 'installer'})

    # Verify extraRoutes, extraAliases, redirMax, caCertificatesConfigMap, private image tag & digest pinning.
    ext_overrides = {
        'buildctlDaemon': {'auth': {'token': 'synthetic'}},
        'packageMirror': {
            'aptYum': {
                'image': {'repository': 'registry.internal/acng', 'tag': '3.7.5'},
                'caCertificatesConfigMap': 'corp-ca-bundle',
                'env': {'redirMax': 2},
                'extraRoutes': {
                    'ubuntu-ports': {
                        'origin': 'https://ports.ubuntu.com/ubuntu-ports',
                        'aliases': ['ports.ubuntu.com/ubuntu-ports'],
                    }
                },
                'extraAliases': {
                    'ubuntu': ['mirrors.aliyun.com/ubuntu'],
                },
            }
        },
    }
    _, ext_cm, _, ext_apt = render_apt_config(chart, ext_overrides)
    ext_acng = ext_cm['data']['acng-package-mirror.conf']
    assert 'RedirMax: 2' in ext_acng
    assert 'Remap-ubuntu-ports: http://ubuntu-ports/ http://ports.ubuntu.com/ubuntu-ports/ ; https://ports.ubuntu.com/ubuntu-ports/' in ext_acng
    assert 'http://mirrors.aliyun.com/ubuntu/' in ext_acng
    assert ext_apt['image'] == 'registry.internal/acng:3.7.5'
    assert 'update-ca-certificates' in ext_apt['command'][2]
    subprocess.run(['/bin/sh', '-n'], input=ext_apt['command'][2], text=True, check=True)
    assert any(m['mountPath'] == CA_CUSTOM_MOUNT for m in ext_apt['volumeMounts'])

    # Verify digest pinning overrides tag.
    digest = 'sha256:' + 'a' * 64
    dig_dep = yaml.safe_load(subprocess.check_output([
        'helm', 'template', 'fixture', str(chart), '--show-only', 'templates/package-mirror-deployment.yaml',
        '--set', 'buildctlDaemon.auth.token=synthetic',
        '--set-string', f'packageMirror.aptYum.image.digest={digest}',
    ]))
    dig_apt = next(c for c in dig_dep['spec']['template']['spec']['containers'] if c['name'] == 'apt-yum')
    assert dig_apt['image'].endswith('@' + digest)

    # Verify invalid inputs fail rendering cleanly.
    for option, message in [
        ('packageMirror.aptYum.env.centosMirror=', 'origin required'),
        ('packageMirror.aptYum.env.epelMirror=http://fixture/a?b', 'one fixed'),
        ('packageMirror.aptYum.env.centosMirror=http://example.com:65536/centos', 'between 1 and 65535'),
        ('packageMirror.aptYum.env.centosMirror=http://example.com:0/centos', 'between 1 and 65535'),
        ('packageMirror.aptYum.env.redirMax=-1', 'between 0 and 10'),
        ('packageMirror.aptYum.env.redirMax=08', 'between 0 and 10'),
        ('packageMirror.aptYum.env.redirMax=11', 'between 0 and 10'),
        ('packageMirror.aptYum.env.redirMax=99999999999999999999999', 'between 0 and 10'),
        ('packageMirror.aptYum.trustedSetupClients[0].namespace=prep', 'nonempty map'),
        ('packageMirror.aptYum.image.digest=bad', 'registry manifest digest'),
        ('packageMirror.aptYum.extraRoutes.debian.origin=https://example.com/debian', 'collides with a built-in route'),
        ('packageMirror.aptYum.extraRoutes._bad.origin=https://example.com/bad', 'must match'),
        ('packageMirror.aptYum.extraRoutes.bad_name.origin=https://example.com/bad', 'must match'),
        (r'packageMirror.aptYum.extraRoutes.a\.\.b.origin=https://example.com/bad', 'must match'),
        ('packageMirror.aptYum.extraAliases.nope[0]=mirrors.example.com/nope', 'unknown route'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=http://mirrors.example.com/ubuntu', 'must be host'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=../debian', 'must be host'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=./debian', 'must be host'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=mirrors.example.com:65536/ubuntu', 'between 1 and 65535'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=mirrors.example.com:0/ubuntu', 'between 1 and 65535'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=deb.debian.org/debian', 'duplicate alias'),
        ('packageMirror.aptYum.extraAliases.ubuntu[0]=DEB.DEBIAN.ORG:80/debian', 'duplicate alias'),
    ]:
        rejected = subprocess.run(
            ['helm', 'template', 'fixture', str(chart), '--set', 'buildctlDaemon.auth.token=synthetic',
             '--set-string', option],
            capture_output=True, text=True,
        )
        assert rejected.returncode != 0 and message in rejected.stderr, (option, rejected.stderr)

    print('PASS rendered single-container apt-yum, extraRoutes/extraAliases, NetworkPolicy and validations', flush=True)
    return cache


def tls_origin(cert, handler):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, cert.with_suffix('.key'))
    server = ThreadingHTTPServer(('127.0.0.1', 443), handler)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    return server


def exercise(running=False, cert=None):
    assert {name for _, name in socket.if_nameindex()} == {'lo'}, 'requires loopback-only namespace'
    counts = Counter()
    denied_connections = []
    fixture_path = '/debian/pool/main/f/fixture/fixture_1_all.deb'
    fixture_bytes = b'synthetic control package'

    class ControlRepository(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != fixture_path:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header('Content-Length', str(len(fixture_bytes)))
            self.end_headers()
            self.wfile.write(fixture_bytes)

        def log_message(self, *args):
            pass

    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            hosts = (['localhost'], ['localhost:443']) if isinstance(self.connection, ssl.SSLSocket) else (
                ['127.0.0.2'], ['127.0.0.2:80'])
            assert self.headers.get_all('Host') in hosts, self.headers.get_all('Host')
            path = unquote(self.path)
            counts[path] += 1
            if self.path.endswith(('/redirect.deb', '/redirect.rpm')):
                self.send_response(302)
                self.send_header('Location', 'http://' + DENIED + '/fixture.deb')
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            if self.path.endswith('/redirect301.deb'):
                self.send_response(301)
                self.send_header('Location', 'http://' + DENIED + '/fixture301.deb')
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            full_body = (path + ' version ' + str(counts[path]) + ' ' + ('P' * 64)).encode()
            last_mod = 'Tue, 02 Dec 2025 12:00:00 GMT'
            if self.headers.get('If-Modified-Since') == last_mod:
                self.send_response(304)
                self.send_header('Last-Modified', last_mod)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header('Content-Length', str(len(full_body)))
            self.send_header('Last-Modified', last_mod)
            self.send_header('Accept-Ranges', 'bytes')
            self.end_headers()
            self.wfile.write(full_body)

        def log_message(self, *args):
            pass

    class Sink(ThreadingHTTPServer):
        def get_request(self):
            sock, addr = super().get_request()
            denied_connections.append(addr)
            return sock, addr

    def stop(p):
        p.terminate()
        p.wait(timeout=10)

    with ExitStack() as stack:
        servers = [
            ThreadingHTTPServer(('127.0.0.2', 80), Origin),
            Sink((DENIED, 80), ControlRepository),
            Sink((DENIED, 443), ControlRepository),
        ]
        if cert:
            servers.append(tls_origin(cert, Origin))
        for server in servers:
            stack.callback(server.server_close)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            stack.callback(server.shutdown)

        # Direct control proves DENIED:80 serves fixture_bytes and Sink counts it.
        control = http.client.HTTPConnection(DENIED, 80, timeout=4)
        try:
            control.request('GET', fixture_path)
            response = control.getresponse()
            assert response.status == 200 and response.read() == fixture_bytes
        finally:
            control.close()
        assert len(denied_connections) == 1

        cfg = (ACNG / 'managed.conf').read_text()
        for directive in ('PassThroughPattern: ^$', 'ForceManaged: 1', 'RedirMax: 0', 'ForwardBtsSoap: 0'):
            assert directive in cfg.splitlines(), directive

        if not running:
            Path('/var/cache/apt-cacher-ng/managed').mkdir(parents=True, exist_ok=True)
            proc = subprocess.Popen([
                '/usr/sbin/apt-cacher-ng', '-c', str(ACNG), 'ForeGround=1',
                'BindAddress=0.0.0.0', 'Port=3142', 'PassThroughPattern=^$',
                'ForceManaged=1', 'RedirMax=0', 'ForwardBtsSoap=0',
                'AdminAuth=locked:' + uuid.uuid4().hex + uuid.uuid4().hex[:16],
            ])
            stack.callback(stop, proc)

        for _ in range(80):
            try:
                if raw_http('GET', '/acng-report.html')[0] == 200:
                    break
            except (OSError, TimeoutError):
                pass
            time.sleep(0.1)
        else:
            raise AssertionError('readiness failed on :3142')

        # Positive: 7 managed routes + aliases (metadata fresh, packages cached)
        for repo, meta, package in (
            ('debian', 'dists/stable/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('ubuntu', 'dists/stable/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('debian-security', 'dists/stable-security/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('centos', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('epel', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('fedora', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('alpine', 'v1/main/x86_64/APKINDEX.tar.gz', 'v1/main/x86_64/fixture-1-r0.apk'),
        ):
            prefix = {
                'epel': 'http://download.fedoraproject.org/pub/epel',
                'fedora': 'http://download.fedoraproject.org/pub/fedora/linux',
                'debian': 'http://deb.debian.org',
                'ubuntu': 'http://archive.ubuntu.com',
                'debian-security': 'http://security.debian.org',
            }.get(repo, '')
            for relative, cacheable in ((meta, False), (package, True)):
                path = '/' + repo + '/' + relative
                for expected in (1, 1 if cacheable else 2):
                    target = prefix + '/' + relative if repo in ('epel', 'fedora') else prefix + path
                    status, _, body = raw_http('GET', target)
                    expected_body = (path + ' version ' + str(expected) + ' ' + ('P' * 64)).encode()
                    assert (status, body) == (200, expected_body), (repo, relative, status, body[:90])
                assert counts[path] == expected
            print('PASS', repo, 'fresh metadata and cached package', flush=True)

        # Positive: RPM caret spellings (^, %5E, %5e)
        for repo, spelling in (('centos', '^'), ('epel', '%5E'), ('fedora', '%5e')):
            target = f'/{repo}/9/Packages/fixture-1{spelling}git-1.noarch.rpm'
            path = unquote(target)
            expected_body = (path + ' version 1 ' + ('P' * 64)).encode()
            for _ in range(2):
                status, _, body = raw_http('GET', target)
                assert (status, body) == (200, expected_body), (target, status, body[:100])
            assert counts[path] == 1
        print('PASS three RPM caret spellings, cold and cached', flush=True)

        # Positive: Keep-Alive + Range + If-Modified-Since
        ka = http.client.HTTPConnection('127.0.0.1', 3142, timeout=5)
        try:
            for idx in range(2):
                ka.request('GET', f'/debian/pool/main/f/fixture/ka_{idx}.deb')
                r = ka.getresponse()
                assert r.status == 200 and len(r.read()) > 0
            ka.request('GET', '/debian/pool/main/f/fixture/ka_0.deb', headers={'Range': 'bytes=0-15'})
            r = ka.getresponse()
            assert r.status == 206 and len(r.read()) == 16
            ka.request('GET', '/debian/pool/main/f/fixture/ka_0.deb',
                       headers={'If-Modified-Since': 'Tue, 02 Dec 2025 12:00:00 GMT'})
            r = ka.getresponse()
            r.read()
            assert r.status == 304
        finally:
            ka.close()
        print('PASS HTTP/1.1 Keep-Alive, Range and If-Modified-Since', flush=True)

        # Negative: legacy root cache outside managed/ must be unreachable (403)
        legacy_payload = b'legacy synthetic package'
        legacy = Path('/var/cache/apt-cacher-ng') / DENIED / 'debian/pool/legacy.deb'
        legacy.parent.mkdir(parents=True, exist_ok=True)
        legacy.write_bytes(legacy_payload)
        (legacy.parent / 'legacy.deb.head').write_text(
            f'HTTP/1.1 200 OK\nContent-Length: {len(legacy_payload)}\n'
            f'X-Original-Source: http://{DENIED}/debian/pool/legacy.deb\n\n'
        )

        before = counts.copy()
        for target, method in [
            ('http://' + DENIED + fixture_path, 'GET'),
            ('/' + DENIED + fixture_path, 'GET'),
            ('http://' + DENIED + '/debian/pool/legacy.deb', 'GET'),
            ('/' + DENIED + '/debian/pool/legacy.deb', 'GET'),
            (DENIED + ':80', 'CONNECT'),
            (DENIED + ':443', 'CONNECT'),
            ('deb.debian.org:443', 'CONNECT'),
            ('/unknown/fixture.rpm', 'GET'),
            ('/centos/../debian/pool/f.deb', 'GET'),
            ('/debian/../../apt-cacher.log', 'GET'),
            ('/debian/%2e%2e/%2e%2e/apt-cacher.log', 'GET'),
        ]:
            status, _, body = raw_http(method, target)
            assert status is not None and 400 <= status < 500, (method, target, status)
            assert legacy_payload not in body
        # POST must return immediate EOF disconnect (status is None without timeout) or 4xx.
        st_post, _, _ = raw_http('POST', '/debian/pool/f.deb', body=b'abc', timeout=3)
        assert st_post is None or 400 <= st_post < 500, st_post
        assert counts == before

        # Negative: upstream 301/302 redirects are never followed server-side (exact code + Location + 0 denied conns).
        for path, expected_code, expected_loc in (
            ('/debian/pool/redirect.deb', 302, 'http://' + DENIED + '/fixture.deb'),
            ('/centos/Packages/redirect.rpm', 302, 'http://' + DENIED + '/fixture.deb'),
            ('/debian/pool/redirect301.deb', 301, 'http://' + DENIED + '/fixture301.deb'),
        ):
            status, headers, _ = raw_http('GET', path)
            assert status == expected_code, (path, status, expected_code)
            assert headers.get('location') == [expected_loc], (path, headers.get('location'), expected_loc)
            assert counts[path] == 1

        # Negative: acng-report.html read probe is 200, admin actions are 401
        assert raw_http('GET', '/acng-report.html')[0] == 200
        for admin_path in (
            '/acng-report.html?doExpire=Start+Scan',
            '/acng-report.html?doImport=Start+Import',
            '/acng-report.html?doCount=Count+Data',
            '/acng-report.html?doDelete=Delete+unreferenced+files',
        ):
            assert raw_http('GET', admin_path)[0] == 401, admin_path

        assert len(denied_connections) == 1, denied_connections
        print('PASS single-container negative vectors, 301/302 redirect checks, admin lock-down and 0 denied conns', flush=True)


def exercise_generation(phase):
    """Verify persistent-volume generational isolation (3b revocation & origin switch)."""
    assert {name for _, name in socket.if_nameindex()} == {'lo'}, 'requires loopback-only namespace'
    counts1, counts2 = Counter(), Counter()

    def make_origin(tag, counter):
        class TaggedOrigin(BaseHTTPRequestHandler):
            def do_GET(self):
                counter[self.path] += 1
                body = f'{tag}:{self.path}:{counter[self.path]}'.encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(body)))
                self.send_header('Last-Modified', 'Tue, 02 Dec 2025 12:00:00 GMT')
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass
        return TaggedOrigin

    with ExitStack() as stack:
        for ip, tag, counter in (('127.0.0.2', 'ORIGIN1', counts1), ('127.0.0.4', 'ORIGIN2', counts2)):
            srv = ThreadingHTTPServer((ip, 80), make_origin(tag, counter))
            stack.callback(srv.server_close)
            threading.Thread(target=srv.serve_forever, daemon=True).start()
            stack.callback(srv.shutdown)

        if phase == 'warm':
            # Warm both an extraRoute (/revoked) and a managed route (/debian) from ORIGIN1.
            for target in ('/revoked/pool/secret.deb', '/debian/pool/main/f/fixture/switch.deb'):
                st1, _, b1 = raw_http('GET', target)
                st2, _, b2 = raw_http('GET', target)
                assert st1 == 200 and st2 == 200 and b1 == b2
                assert b1.startswith(f'ORIGIN1:{target}:1'.encode()), b1
                assert counts1[target] == 1
            print('PASS gen1 warmed /revoked and /debian on persistent volume', flush=True)
        elif phase == 'unchanged-restart':
            # Control: restarting with identical config must still serve warm cache with 0 origin hits.
            st, _, body = raw_http('GET', '/revoked/pool/secret.deb')
            assert st == 200 and body == b'ORIGIN1:/revoked/pool/secret.deb:1', (st, body)
            assert counts1['/revoked/pool/secret.deb'] == 0, counts1
            print('PASS gen1 unchanged-config restart preserved warm cache hit (0 origin hits)', flush=True)
        elif phase == 'revoked-and-switched':
            # Gen2 on the SAME persistent volume: /revoked removed, /debian origin switched to ORIGIN2.
            st_rev, _, b_rev = raw_http('GET', '/revoked/pool/secret.deb')
            assert st_rev == 403 and b'ORIGIN1' not in b_rev, (st_rev, b_rev[:120])
            st1, _, b1 = raw_http('GET', '/debian/pool/main/f/fixture/switch.deb')
            st2, _, b2 = raw_http('GET', '/debian/pool/main/f/fixture/switch.deb')
            assert st1 == 200 and st2 == 200 and b1 == b2
            assert b1 == b'ORIGIN2:/debian/pool/main/f/fixture/switch.deb:1', b1
            assert counts1['/debian/pool/main/f/fixture/switch.deb'] == 0, counts1
            assert counts2['/debian/pool/main/f/fixture/switch.deb'] == 1, counts2
            print('PASS gen2 isolated revoked route (403) and switched origin cleanly on reused PVC', flush=True)


def issue_fixture_certs(directory, helper):
    def openssl(*args):
        subprocess.run(['docker', 'run', '--rm', '--pull=never', '--network', 'none',
                        '-v', f'{directory}:/tls', '-w', '/tls', helper, 'openssl', *args],
                       check=True, capture_output=True)

    openssl('req', '-new', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
            '-subj', '/CN=mirror test CA', '-keyout', 'ca.key', '-out', 'ca.crt',
            '-addext', 'basicConstraints=critical,CA:TRUE')
    for host in ('localhost', 'other.invalid'):
        openssl('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=' + host,
                '-addext', 'subjectAltName=DNS:' + host, '-keyout', host + '.key', '-out', 'leaf.csr')
        openssl('x509', '-req', '-in', 'leaf.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key',
                '-CAcreateserial', '-days', '1', '-copy_extensions', 'copy', '-out', host + '.crt')


def check_tls_rejection(cert):
    assert {name for _, name in socket.if_nameindex()} == {'lo'}
    names, requests = [], []

    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'unexpected package')

        def log_message(self, *args):
            pass

    with tls_origin(cert, Origin) as server:
        server.socket.context.set_servername_callback(lambda sock, name, ctx: names.append(name))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            status, _, _ = raw_http('GET', '/centos/Packages/' + cert.stem + '.rpm', timeout=15)
            assert status is not None and status >= 400, status
            assert names and set(names) == {'localhost'} and not requests, (names, requests)
            print(f'PASS rejected {cert.name}: HTTP {status}, SNI localhost, zero origin GETs', flush=True)
        finally:
            server.shutdown()
            thread.join()


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


def start_rendered_container(name, cache, managed_dir, cache_mount, ca_dir, stack):
    cache_path = '/var/cache/apt-cacher-ng'
    args = ['run', '-d', '--pull=never', '--name', name, '--network', 'none']
    for entry in cache.get('env', []):
        args += ['--env', entry['name'] + '=' + entry['value']]
    for mount in cache['volumeMounts']:
        target = mount['mountPath']
        if target == cache_path:
            args += ['--mount', cache_mount]
        elif target == CA_CUSTOM_MOUNT:
            assert mount['readOnly'] and ca_dir is not None
            args += ['--mount', f'type=bind,src={ca_dir},dst={target},readonly']
        else:
            assert mount['readOnly']
            args += ['--mount', f'type=bind,src={managed_dir},dst={target},readonly']
    command = cache['command']
    docker(*args, '--entrypoint', command[0], cache['image'], *command[1:])
    stack.callback(docker, 'rm', '-f', name)


def await_ready(shared_net, client):
    for _ in range(40):
        if subprocess.run(
            ['docker', 'run', '--pull=never', '--rm', '--network', shared_net, client, 'python3', '-c',
             'import http.client; c = http.client.HTTPConnection("127.0.0.1", 3142, timeout=3); '
             'c.request("GET", "/acng-report.html"); assert c.getresponse().status == 200'],
            capture_output=True, timeout=10,
        ).returncode == 0:
            return
        time.sleep(0.25)
    raise AssertionError('apt-yum readiness failed')


def test_image(work, chart, helper, client, stack):
    cache_no_ca = prepare(work, chart, helper)
    name = 'apt-mirror-test-' + uuid.uuid4().hex[:12]
    volume = docker('volume', 'create', '--name', name)
    stack.callback(docker, 'volume', 'rm', volume)
    cache_mount = f'type=volume,src={volume},dst=/var/cache/apt-cacher-ng,volume-nocopy'

    managed_no_ca = work / 'acng-noca'
    managed_no_ca.mkdir()
    (work / 'managed.conf').rename(managed_no_ca / 'managed.conf')

    certs = work / 'certs'
    certs.mkdir()
    issue_fixture_certs(certs, helper)
    ca_custom_dir = work / 'ca-custom'
    ca_custom_dir.mkdir()
    (ca_custom_dir / 'fixture.crt').write_bytes((certs / 'ca.crt').read_bytes())

    # 1. Start container WITHOUT custom CA: untrusted HTTPS origin must be rejected.
    c_noca = name + '-noca'
    image_id = docker('image', 'inspect', '--format', '{{.Id}}', helper)
    start_rendered_container(c_noca, cache_no_ca, managed_no_ca, cache_mount, None, stack)
    assert docker('inspect', '--format', '{{.Image}}', c_noca) == image_id
    await_ready('container:' + c_noca, client)
    subprocess.run([
        'docker', 'run', '--pull=never', '--rm', '--network', 'container:' + c_noca,
        '-v', f'{Path(__file__).resolve()}:/test.py:ro', '-v', f'{certs}:/tls:ro',
        client, 'python3', '/test.py', '--reject-tls', '/tls/localhost.crt',
    ], check=True)
    docker('stop', c_noca)

    # 2. Start container WITH real rendered caCertificatesConfigMap mount & update-ca-certificates branch.
    work_ca = work / 'acng-ca'
    work_ca.mkdir()
    cache_ca = prepare(work_ca, chart, helper, ca_configmap='fixture-ca')
    c_ca = name + '-ca'
    start_rendered_container(c_ca, cache_ca, work_ca, cache_mount, ca_custom_dir, stack)
    await_ready('container:' + c_ca, client)
    fixture_ca = [
        'docker', 'run', '--pull=never', '--rm', '--network', 'container:' + c_ca,
        '--mount', cache_mount, '-v', f'{work_ca}:{ACNG}:ro',
        '-v', f'{Path(__file__).resolve()}:/test.py:ro', '-v', f'{certs}:/tls:ro',
        client, 'python3', '/test.py',
    ]
    subprocess.run([*fixture_ca, '--exercise-running', '--tls-cert', '/tls/localhost.crt'], check=True)
    subprocess.run([*fixture_ca, '--reject-tls', '/tls/other.invalid.crt'], check=True)
    docker('stop', c_ca)
    print('PASS real rendered caCertificatesConfigMap mount, HTTPS CA/SAN checks and main suite', flush=True)

    # 3. Persistent-volume generational isolation (3b): warm -> unchanged restart -> revoke + origin switch.
    pvc_vol = docker('volume', 'create', '--name', name + '-pvc')
    stack.callback(docker, 'volume', 'rm', pvc_vol)
    pvc_mount = f'type=volume,src={pvc_vol},dst=/var/cache/apt-cacher-ng,volume-nocopy'

    gen1_dir = work / 'acng-gen1'
    gen1_dir.mkdir()
    cache_gen1 = prepare(
        gen1_dir, chart, helper, persistence=True, apt_mirror=ORIGIN,
        extra_routes={'revoked': {'origin': ORIGIN + '/revoked'}},
    )
    c_gen1 = name + '-gen1'
    start_rendered_container(c_gen1, cache_gen1, gen1_dir, pvc_mount, None, stack)
    await_ready('container:' + c_gen1, client)
    subprocess.run([
        'docker', 'run', '--pull=never', '--rm', '--network', 'container:' + c_gen1,
        '-v', f'{Path(__file__).resolve()}:/test.py:ro',
        client, 'python3', '/test.py', '--exercise-gen', 'warm',
    ], check=True)
    docker('restart', c_gen1)
    await_ready('container:' + c_gen1, client)
    subprocess.run([
        'docker', 'run', '--pull=never', '--rm', '--network', 'container:' + c_gen1,
        '-v', f'{Path(__file__).resolve()}:/test.py:ro',
        client, 'python3', '/test.py', '--exercise-gen', 'unchanged-restart',
    ], check=True)
    docker('stop', c_gen1)

    gen2_dir = work / 'acng-gen2'
    gen2_dir.mkdir()
    cache_gen2 = prepare(gen2_dir, chart, helper, persistence=True, apt_mirror=ORIGIN2)
    c_gen2 = name + '-gen2'
    start_rendered_container(c_gen2, cache_gen2, gen2_dir, pvc_mount, None, stack)
    await_ready('container:' + c_gen2, client)
    subprocess.run([
        'docker', 'run', '--pull=never', '--rm', '--network', 'container:' + c_gen2,
        '-v', f'{Path(__file__).resolve()}:/test.py:ro',
        client, 'python3', '/test.py', '--exercise-gen', 'revoked-and-switched',
    ], check=True)
    docker('stop', c_gen2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--chart-dir', type=Path, default=CHART)
    parser.add_argument('--baseline-ref', help='verify this historical chart lacks ForceManaged / managed CacheDir (render only)')
    parser.add_argument('--render-only', action='store_true', help='run offline Helm, NetworkPolicy, cache-gc and apt-proxy-detect checks only')
    parser.add_argument('--prepare', type=Path)
    parser.add_argument('--exercise', action='store_true')
    parser.add_argument('--exercise-running', action='store_true', help='use already-running chart container')
    parser.add_argument('--exercise-gen', choices=('warm', 'unchanged-restart', 'revoked-and-switched'), help=argparse.SUPPRESS)
    parser.add_argument('--helper-image', help='test this previously pulled/built local helper repository:tag')
    parser.add_argument('--client-image', help='use this local Python fixture image without pulling it')
    parser.add_argument('--tls-cert', type=Path, help=argparse.SUPPRESS)
    parser.add_argument('--reject-tls', type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.baseline_ref:
        import io
        import tarfile
        import yaml
        ref = subprocess.check_output(['git', '-C', str(args.chart_dir), 'rev-parse',
                                       '--verify', '--end-of-options', args.baseline_ref + '^{commit}'], text=True).strip()
        with tempfile.TemporaryDirectory() as tmp:
            archive = subprocess.check_output(['git', '-C', str(args.chart_dir.resolve().parent), 'archive', ref, 'chart'])
            with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
                tar.extractall(tmp, filter='data')
            rendered = subprocess.check_output(['helm', 'template', 'fixture', str(Path(tmp) / 'chart'),
                                                '--set', 'buildkit.enabled=false',
                                                '--show-only', 'templates/package-mirror-configmap.yaml'])
            old = yaml.safe_load(rendered)['data']['acng-package-mirror.conf']
            assert 'ForceManaged: 1' not in old and 'PassThroughPattern: .*' in old
        print('PASS historical chart rendered without managed egress restrictions', flush=True)
    if args.render_only:
        with tempfile.TemporaryDirectory() as tmp:
            prepare(Path(tmp), args.chart_dir)
    elif args.prepare:
        prepare(args.prepare, args.chart_dir)
    elif args.reject_tls:
        check_tls_rejection(args.reject_tls)
    elif args.exercise_gen:
        exercise_generation(args.exercise_gen)
    elif args.exercise or args.exercise_running:
        exercise(running=args.exercise_running, cert=args.tls_cert)
    else:
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            helper = args.helper_image
            if not helper:
                helper = 'apt-mirror-test:' + uuid.uuid4().hex
                subprocess.run(['docker', 'build', '-q', '-t', helper, str(args.chart_dir / 'images/apt-cacher-ng')], check=True)
                stack.callback(docker, 'image', 'rm', helper)
            client = args.client_image
            if not client:
                dependency = json.loads((args.chart_dir.parent / 'tests/e2e/dependencies.json').read_text())['images']['python']
                client = dependency['repository'] + '@' + dependency['platforms']['amd64']
                docker('pull', '--platform', 'linux/amd64', client)
            test_image(Path(tmp), args.chart_dir, helper, client, stack)


if __name__ == '__main__':
    main()
