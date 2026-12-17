#!/usr/bin/env python3
"""Exercise the chart's two real listeners against loopback fixtures."""
import argparse
from collections import Counter
from contextlib import ExitStack
import http.client
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import socket
import subprocess
import tempfile
import threading
import time
import uuid

CHART = Path(__file__).resolve().parent
ACNG = Path('/etc/package-mirror/acng')
FRONT = Path('/etc/package-mirror/apt-front.conf')
ORIGIN = 'http://127.0.0.2'
DENIED = '127.0.0.3'


def prepare(dest, chart, image=None):
    # Render first on the host so the test container needs no Helm downloads.
    import yaml
    values = {'aptMirror': ORIGIN, 'debianSecurityMirror': ORIGIN + '/debian-security'}
    for repo in ('centos', 'epel', 'fedora', 'alpine'):
        values[repo + 'Mirror'] = ORIGIN + '/' + repo
    overrides = {'buildctlDaemon': {'auth': {'token': 'synthetic'}}, 'packageMirror': {
        'aptYum': {'env': values, 'trustedSetupClients': [
            {'namespace': 'prep', 'podLabels': {'app': 'installer'}}]}}}
    if image:
        repository, tag = image.rsplit(':', 1)
        overrides['packageMirror']['aptYum']['image'] = {'repository': repository, 'managedTag': tag, 'pullPolicy': 'Never'}
    manifests = list(yaml.safe_load_all(subprocess.check_output(
        ['helm', 'template', 'fixture', str(chart), '-f', '-'], input=yaml.safe_dump(overrides).encode())))
    def obj(kind, name):
        return next(o for o in manifests if o and o['kind'] == kind and o['metadata']['name'] == name)
    dep = obj('Deployment', 'package-mirror')['spec']['template']
    pod = dep['spec']
    containers = {c['name']: c for c in pod['containers']}
    cache, front = containers['apt-yum'], containers['apt-front']
    assert cache['command'] == ['/usr/local/bin/apt-cacher-ng-managed']
    assert front['command'][2] == str(FRONT)
    published = yaml.safe_load((chart / 'Chart.yaml').read_text())['annotations']['buildkit-service/apt-helper-tag']
    assert cache['image'] == front['image']
    if image:
        assert cache['image'] == image
    else:
        assert cache['image'].endswith(':' + published)
    volumes = {v['name']: v for v in pod['volumes']}
    for c, mountpath in ((cache, ACNG), (front, FRONT)):
        mount = next(m for m in c['volumeMounts'] if m['mountPath'] == str(mountpath))
        config = volumes[mount['name']]['configMap']
        data = obj('ConfigMap', config['name'])['data']
        if mountpath == ACNG:
            assert config['items'] == [{'key': 'acng-package-mirror.conf', 'path': 'managed.conf'}]
            path, content = dest / 'managed.conf', data[config['items'][0]['key']]
        else:
            path, content = dest / 'apt-front.conf', data[mount['subPath']]
        path.write_text(content)
    port = front['ports'][0]
    for service in ('apt-yum', 'apk'):
        route = obj('Service', service)['spec']['ports'][0]
        assert (route['port'], route['targetPort'], port['containerPort']) == (80, port['name'], 3142)
    policy = obj('NetworkPolicy', 'package-mirror-apt-ingress')['spec']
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
    # Empty peers on Kubernetes means unrestricted access, so a mirror-only
    # install with no setup clients must omit the APT ingress rule entirely.
    legacy = list(yaml.safe_load_all(subprocess.check_output([
        'helm', 'template', 'fixture', str(chart), '--show-only', 'templates/package-mirror-networkpolicy.yaml',
        '--set', 'buildkit.enabled=false,packageMirror.networkPolicy.enabled=true'])))
    broad, managed = legacy
    assert broad['spec']['podSelector']['matchExpressions'] == [
        {'key': 'buildkit-service/managed-apt', 'operator': 'DoesNotExist'}]
    assert all({'port': port['name']} not in r['ports'] and r['from'] for r in managed['spec']['ingress'])
    for option, message in [('packageMirror.aptYum.env.centosMirror=', 'origin required'),
                            ('packageMirror.aptYum.env.epelMirror=http://fixture/a?b', 'one fixed'),
                            ('packageMirror.aptYum.trustedSetupClients[0].namespace=prep', 'nonempty map'),
                            ('packageMirror.aptYum.image.tag=old-private', 'legacy aptYum.image.tag'),
                            ('packageMirror.aptYum.image.managedTag=latest', 'versioned managed helper'),
                            ('packageMirror.aptYum.image.digest=bad', 'registry manifest digest')]:
        rejected = subprocess.run(['helm', 'template', 'fixture', str(chart), '--set', 'buildkit.enabled=false',
                                   '--set-string', option], capture_output=True, text=True)
        assert rejected.returncode != 0 and message in rejected.stderr, (option, rejected.stderr)
    print('PASS rendered mounts, Service routing and build/setup/runtime selectors', flush=True)
    return cache, front


def exercise(running=False):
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
            assert self.headers.get_all('Host') in (['127.0.0.2'], ['127.0.0.2:80'])
            counts[self.path] += 1
            if self.path.endswith('/redirect.deb'):
                self.send_response(302)
                self.send_header('Location', 'http://' + DENIED + '/fixture.deb')
                body = b''
            else:
                self.send_response(200)
                body = (self.path + ' version ' + str(counts[self.path])).encode()
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Last-Modified', 'Tue, 02 Dec 2025 12:00:00 GMT')
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    class Sink(ThreadingHTTPServer):
        def get_request(self):
            sock, addr = super().get_request()
            denied_connections.append(addr)
            return sock, addr

    def request(target, method='GET'):
        c = http.client.HTTPConnection('127.0.0.1', 3142, timeout=4)
        try:
            c.request(method, target)
            r = c.getresponse()
            return r.status, r.read(), r.getheader('Location')
        finally:
            c.close()

    def stop(p):
        p.terminate()
        p.wait(timeout=10)

    with ExitStack() as stack:
        for server in (ThreadingHTTPServer(('127.0.0.2', 80), Origin),
                       Sink((DENIED, 80), ControlRepository), Sink((DENIED, 443), ControlRepository)):
            stack.callback(server.server_close)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            stack.callback(server.shutdown)
        # A direct control proves the object exists on the second loopback
        # repository. Every subsequent connection to either denied port fails the test.
        control = http.client.HTTPConnection(DENIED, 80, timeout=4)
        try:
            control.request('GET', fixture_path)
            response = control.getresponse()
            assert response.status == 200 and response.read() == fixture_bytes
        finally:
            control.close()
        assert len(denied_connections) == 1
        cfg = (ACNG / 'managed.conf').read_text()
        assert all(s in cfg.splitlines() for s in ('PassThroughPattern: ^$', 'ForceManaged: 1', 'RedirMax: 0'))
        if not running:
            command = ['/usr/sbin/nginx', '-c', str(FRONT), '-g', 'daemon off;', '-e', 'stderr']
            loaded = subprocess.check_output(command + ['-T'], text=True)
            assert FRONT.read_text().strip() in loaded
            for args in (['/usr/local/bin/apt-cacher-ng-managed'], command):
                stack.callback(stop, subprocess.Popen(args))
        for _ in range(80):
            try:
                if request('/acng-report.html')[0] == 200:
                    break
            except OSError:
                pass
            time.sleep(.1)
        else:
            raise AssertionError('readiness failed')
        for repo, meta, package in (
            ('debian', 'dists/stable/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('ubuntu', 'dists/stable/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('debian-security', 'dists/stable-security/InRelease', 'pool/main/f/fixture/fixture_1_all.deb'),
            ('centos', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('epel', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('fedora', '9/repodata/repomd.xml', '9/Packages/fixture-1-1.noarch.rpm'),
            ('alpine', 'v1/main/x86_64/APKINDEX.tar.gz', 'v1/main/x86_64/fixture-1-r0.apk'),
        ):
            prefix = {'epel': 'http://download.fedoraproject.org/pub/epel',
                      'fedora': 'http://download.fedoraproject.org/pub/fedora/linux',
                      'debian': 'http://deb.debian.org', 'ubuntu': 'http://archive.ubuntu.com',
                      'debian-security': 'http://security.debian.org'}.get(repo, '')
            for relative, cacheable in ((meta, False), (package, True)):
                path = '/' + repo + '/' + relative
                for expected in (1, 1 if cacheable else 2):
                    target = prefix + '/' + relative if repo in ('epel', 'fedora') else prefix + path
                    status, body, _ = request(target)
                    assert (status, body) == (200, (path + ' version ' + str(expected)).encode()), (repo, relative, status, body[:90])
                assert counts[path] == expected
            print('PASS', repo, 'fresh metadata and cached package', flush=True)
        # A complete, otherwise valid package from an old host-keyed cache must
        # also go through admission, even when the filesystem already contains it.
        legacy = Path('/var/cache/apt-cacher-ng') / DENIED / 'debian/pool/legacy.deb'
        legacy.parent.mkdir(parents=True, exist_ok=True)
        legacy.write_bytes(b'legacy synthetic package')
        status, body, _ = request('/debian/pool/main/f/fixture/fixture_1_all.deb', 'HEAD')
        assert status == 200 and body == b''
        before = counts.copy()
        # The same synthetic payload is already warm under an approved route.
        for target, method in [
            ('http://' + DENIED + fixture_path, 'GET'),
            ('http://' + DENIED + '/debian/pool/legacy.deb', 'GET'),
            (DENIED + ':80', 'CONNECT'), (DENIED + ':443', 'CONNECT'), ('/unknown/fixture.rpm', 'GET'),
            ('/debian/pool/f.deb', 'POST'), ('/centos/../debian/pool/f.deb', 'GET'),
            ('/debian/%2e%2e/f.deb', 'GET'), ('/debian/f.deb?q=x', 'GET')
        ]:
            assert 400 <= request(target, method)[0] < 500
        assert counts == before
        status, _, location = request('/debian/pool/redirect.deb')
        assert status >= 400 and location is None, (status, location)
        assert counts['/debian/pool/redirect.deb'] == 1
        assert len(denied_connections) == 1, denied_connections
        print('PASS cold/warm denials, tunnel and redirect rejection; unauthorized connections = 0', flush=True)


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True).strip()


def test_image(work, chart, helper, client, stack):
    cache, front = prepare(work, chart, helper)
    name = 'apt-mirror-test-' + uuid.uuid4().hex[:12]
    volume = docker('volume', 'create', '--name', name)
    stack.callback(docker, 'volume', 'rm', volume)
    cache_path = '/var/cache/apt-cacher-ng'
    cache_mount = f'type=volume,src={volume},dst={cache_path},volume-nocopy'
    missing = docker('create', '--pull=never', '--network', 'none', helper)
    stack.callback(docker, 'rm', '-f', missing)
    docker('start', missing)
    status = subprocess.check_output(['docker', 'wait', missing], text=True, timeout=10).strip()
    assert status == '1', 'absent managed config must stop startup'
    managed = work / 'acng'
    managed.mkdir()
    (work / 'managed.conf').rename(managed / 'managed.conf')
    shared_net = 'container:' + name + '-apt-yum'
    image_id = docker('image', 'inspect', '--format', '{{.Id}}', helper)
    for spec in (cache, front):
        container = name + '-' + spec['name']
        network = 'none' if spec is cache else shared_net
        args = ['run', '-d', '--pull=never', '--name', container, '--network', network]
        for entry in spec.get('env', []):
            args += ['--env', entry['name'] + '=' + entry['value']]
        for mount in spec['volumeMounts']:
            target = mount['mountPath']
            if target == cache_path:
                args += ['--mount', cache_mount]
            else:
                source = managed if target == str(ACNG) else work / mount['subPath']
                assert mount['readOnly']
                args += ['--mount', f'type=bind,src={source},dst={target},readonly']
        # The default chart uses the image's own user and group.
        assert spec.get('securityContext', {}) == {}
        command = spec['command']
        docker(*args, '--entrypoint', command[0], spec['image'], *command[1:])
        stack.callback(docker, 'rm', '-f', container)
        assert docker('inspect', '--format', '{{.Image}}', container) == image_id
    loaded = docker('exec', name + '-apt-front', *front['command'], '-T')
    assert (work / 'apt-front.conf').read_text().strip() in loaded
    assert docker('exec', name + '-apt-yum', 'cat', str(ACNG / 'managed.conf')) == (managed / 'managed.conf').read_text().strip()
    print('PASS both rendered containers use ' + image_id, flush=True)
    docker_args = ['docker', 'run', '--pull=never', '--rm', '--network', shared_net, '--mount', cache_mount,
                   '-v', f'{managed}:{ACNG}:ro', '-v', f'{Path(__file__).resolve()}:/test.py:ro']
    subprocess.run([*docker_args, client, 'python3', '/test.py', '--exercise-running'], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--chart-dir', type=Path, default=CHART)
    parser.add_argument('--baseline-ref', help='also check that this historical chart lacks the managed listeners (render only)')
    parser.add_argument('--prepare', type=Path)
    parser.add_argument('--exercise', action='store_true')
    parser.add_argument('--exercise-running', action='store_true', help='use already-running chart containers')
    parser.add_argument('--helper-image', help='test this previously built local helper repository:tag')
    parser.add_argument('--client-image', help='use this local Python fixture image without pulling it')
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
            old = yaml.safe_load(rendered)['data']
            assert 'apt-front.conf' not in old and 'acng-package-mirror.conf' in old
        print('PASS historical chart rendered without a managed front end', flush=True)
    if args.prepare:
        prepare(args.prepare, args.chart_dir)
    elif args.exercise or args.exercise_running:
        exercise(running=args.exercise_running)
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
