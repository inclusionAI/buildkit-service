import json
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest
import yaml

ROOT=Path(__file__).resolve().parents[2]
ACK_ADDRESS_TYPE = 'service.beta.kubernetes.io/alibaba-cloud-loadbalancer-address-type'


class ChartTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.helm=shutil.which('helm') or str(ROOT/'artifacts/e2e-tools/bin/helm')
        if not Path(cls.helm).is_file():raise unittest.SkipTest('Run make e2e-setup to install Helm')

    def render(self, *settings, chart='chart', string_settings=(), annotations=None, inline_token=True):
        args = [self.helm, 'template', 'test', str(chart)]
        if inline_token:
            args.extend(['--set', 'buildctlDaemon.auth.token=validation-placeholder'])
        for setting in settings:args.extend(['--set',setting])
        for setting in string_settings:
            args.extend(['--set-string', setting])
        if annotations is not None:
            args.extend(['--set-json', f'buildctlDaemon.privateService.annotations={json.dumps(annotations)}'])
        result=subprocess.run(args,cwd=ROOT,capture_output=True,text=True,check=True)
        return list(yaml.safe_load_all(result.stdout))

    def test_default_does_not_require_operator_or_collector(self):
        docs=self.render()
        self.assertFalse(any(d.get('kind') in ('PodMonitor','PrometheusRule') for d in docs))
        for d in docs:
            if d.get('kind')=='Deployment':
                for c in d['spec']['template']['spec']['containers']:
                    self.assertFalse(any(e['name'].startswith('OTEL_') for e in c.get('env',[])))

    def test_existing_daemon_token_secret_stays_out_of_helm_manifest(self):
        docs = self.render(
            'buildctlDaemonCanary.enabled=true',
            'buildctlDaemonCanary.image=buildctl-daemon:canary',
            string_settings=('buildctlDaemon.auth.existingSecretName=123',),
            inline_token=False,
        )
        secrets = {d['metadata']['name'] for d in docs if d.get('kind') == 'Secret'}
        self.assertNotIn('123', secrets)
        self.assertNotIn('buildkit-service-buildctl-daemon-token', secrets)
        deployments = {d['metadata']['name']: d for d in docs if d.get('kind') == 'Deployment'}
        for name in ('buildkit-service-buildctl-daemon', 'buildkit-service-buildctl-daemon-canary'):
            with self.subTest(deployment=name):
                volumes = deployments[name]['spec']['template']['spec']['volumes']
                secret = next(v['secret'] for v in volumes if v['name'] == 'daemon-token')
                self.assertEqual(secret['secretName'], '123')
                self.assertEqual(secret['items'], [{'key': 'token', 'path': 'token'}])

    def test_daemon_requires_a_token_unless_a_secret_is_supplied(self):
        with self.assertRaises(subprocess.CalledProcessError) as failure:
            self.render(inline_token=False)
        self.assertIn('buildctlDaemon.auth.token is required', failure.exception.stderr)

    def test_external_daemon_secret_preserves_canary_override(self):
        docs = self.render(
            'buildctlDaemon.auth.existingSecretName=primary-token',
            'buildctlDaemonCanary.enabled=true',
            'buildctlDaemonCanary.image=buildctl-daemon:canary',
            'buildctlDaemonCanary.tokenSecretName=canary-token',
            inline_token=False,
        )
        mounted = {
            doc['metadata']['name']: volume['secret']['secretName']
            for doc in docs if doc['kind'] == 'Deployment'
            for volume in doc['spec']['template']['spec'].get('volumes', [])
            if volume['name'] == 'daemon-token'
        }
        self.assertEqual(mounted, {
            'buildkit-service-buildctl-daemon': 'primary-token',
            'buildkit-service-buildctl-daemon-canary': 'canary-token',
        })

    def test_private_daemon_service_is_opt_in_and_targets_same_pods(self):
        default=self.render()
        self.assertFalse(any(d.get('kind')=='Service' and d['metadata']['name']=='buildctl-daemon-private' for d in default))
        docs = self.render(
            'buildctlDaemon.privateService.enabled=true',
            'buildctlDaemon.privateService.allocateLoadBalancerNodePorts=false',
            'buildctlDaemon.publicService.enabled=true',
            annotations={ACK_ADDRESS_TYPE: 'intranet'},
        )
        services={d['metadata']['name']:d for d in docs if d.get('kind')=='Service'}
        self.assertEqual(services['buildctl-daemon-private']['metadata']['annotations'][ACK_ADDRESS_TYPE], 'intranet')
        private=services['buildctl-daemon-private']['spec']
        self.assertEqual(private['type'],'LoadBalancer')
        self.assertFalse(private['allocateLoadBalancerNodePorts'])
        self.assertEqual(private['ports'][0]['port'],80)
        self.assertEqual(private['ports'][0]['targetPort'],'http')
        self.assertEqual(private['selector'],services['buildkit-service-buildctl-daemon']['spec']['selector'])
        self.assertEqual(private['selector'],services['buildctl-daemon-public']['spec']['selector'])

    def test_private_daemon_service_rejects_missing_or_public_annotations(self):
        for annotations in (
            {},
            {'unrelated.example.com/annotation': 'intranet'},
            {ACK_ADDRESS_TYPE: 'internet'},
            {ACK_ADDRESS_TYPE: 'internet', 'networking.gke.io/load-balancer-type': 'Internal'},
        ):
            with self.subTest(annotations=annotations):
                with self.assertRaises(subprocess.CalledProcessError) as failure:
                    self.render('buildctlDaemon.privateService.enabled=true', annotations=annotations)
                self.assertIn('buildctlDaemon.privateService.annotations', failure.exception.stderr)

    def test_private_daemon_service_accepts_supported_internal_annotations(self):
        for annotation, value in (
            ('service.beta.kubernetes.io/aws-load-balancer-scheme', 'internal'),
            ('service.beta.kubernetes.io/azure-load-balancer-internal', 'true'),
            ('networking.gke.io/load-balancer-type', 'Internal'),
        ):
            with self.subTest(annotation=annotation):
                docs = self.render('buildctlDaemon.privateService.enabled=true', annotations={annotation: value})
                service = next(d for d in docs
                               if d.get('kind') == 'Service' and d['metadata']['name'] == 'buildctl-daemon-private')
                self.assertEqual(service['metadata']['annotations'][annotation], value)

    def test_private_daemon_service_with_reused_legacy_defaults(self):
        # --reuse-values replaces the chart defaults with values from the old release.
        with TemporaryDirectory() as directory:
            chart = Path(directory) / 'chart'
            shutil.copytree(ROOT / 'chart', chart)
            values_path = chart / 'values.yaml'
            values = yaml.safe_load(values_path.read_text())
            del values['buildctlDaemon']['privateService']
            del values['buildctlDaemon']['auth']['existingSecretName']
            values_path.write_text(yaml.safe_dump(values))

            docs = self.render(chart=chart)
            names = {d['metadata']['name'] for d in docs if d.get('kind') == 'Service'}
            self.assertIn('buildkit-service-buildctl-daemon', names)
            self.assertNotIn('buildctl-daemon-private', names)

            docs = self.render(
                'buildctlDaemon.privateService.enabled=true',
                chart=chart,
                annotations={ACK_ADDRESS_TYPE: 'intranet'},
            )
            service = next(d for d in docs if d.get('kind') == 'Service' and d['metadata']['name'] == 'buildctl-daemon-private')
            self.assertTrue(service['spec']['allocateLoadBalancerNodePorts'])
            self.assertEqual(service['spec']['ports'], [{'name': 'http', 'port': 80, 'protocol': 'TCP', 'targetPort': 'http'}])

    def test_pod_identity_otel_secret_refs_and_monitor_ports(self):
        docs=self.render('observability.workerMetrics.enabled=true','observability.workerState.enabled=true','observability.tracing.enabled=true','observability.tracing.endpoint=https://collector:4317','observability.tracing.headersSecretName=otel-headers','observability.tracing.caSecretName=otel-ca','observability.podMonitor.enabled=true','observability.prometheusRule.enabled=true','observability.dashboard.enabled=true')
        monitors=[d for d in docs if d.get('kind')=='PodMonitor']
        self.assertGreaterEqual(len(monitors),6)
        deployments=[d for d in docs if d.get('kind') in ('Deployment','StatefulSet')]
        for monitor in monitors:
            selector=monitor['spec']['selector']['matchLabels']
            candidates=[d for d in deployments if all(d['spec']['template']['metadata']['labels'].get(k)==v for k,v in selector.items())]
            self.assertTrue(candidates,monitor)
            for candidate in candidates:
                ports={p['name'] for c in candidate['spec']['template']['spec']['containers'] for p in c.get('ports',[])}
                for ep in monitor['spec']['podMetricsEndpoints']:self.assertIn(ep['port'],ports)
        worker=next(d for d in deployments if d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/component')=='buildkitd')
        env={e['name']:e for e in worker['spec']['template']['spec']['containers'][0]['env']}
        self.assertEqual(env['OTEL_EXPORTER_OTLP_HEADERS']['valueFrom']['secretKeyRef']['name'],'otel-headers')
        self.assertIn('$(POD_UID)',env['OTEL_RESOURCE_ATTRIBUTES']['value'])
        self.assertEqual(env['OTEL_EXPORTER_OTLP_CERTIFICATE']['value'],'/var/run/secrets/otel/ca.crt')
        self.assertTrue(any(d.get('kind')=='PrometheusRule' for d in docs))
        dashboard=next(d for d in docs if d.get('kind')=='ConfigMap' and 'buildkit-service.json' in d.get('data',{}))
        self.assertGreater(len(json.loads(dashboard['data']['buildkit-service.json'])['panels']),10)

    def test_invalid_tracing_configuration_fails_render(self):
        with self.assertRaises(subprocess.CalledProcessError):self.render('observability.tracing.enabled=true')

    def test_worker_observability_without_generated_buildkit_config(self):
        docs=self.render('buildkitdConfig.enabled=false','observability.workerMetrics.enabled=true','observability.tracing.enabled=true','observability.tracing.endpoint=http://collector:4317')
        worker=next(d for d in docs if d.get('kind')=='Deployment' and d['spec']['template']['metadata']['labels'].get('app.kubernetes.io/component')=='buildkitd')
        command=worker['spec']['template']['spec']['containers'][0]['command']
        self.assertEqual(command[command.index('--debugaddr')+1],'0.0.0.0:6060')
        self.assertIn('--log-format=json',command)


if __name__=='__main__':unittest.main()
