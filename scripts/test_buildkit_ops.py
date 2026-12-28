"""Offline maintenance tests. Never invoke kubectl."""
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import buildkit_ops as ops


def pod(name, role, ready=True):
    labels = {ops.INSTANCE: "example", ops.ROLE: role}
    if role == "worker":
        labels = {"example-pool": "standard", "app.kubernetes.io/component": "buildkitd"}
    if role == "filestore":
        labels[ops.SHARD] = name
    return {"metadata": {"name": name, "labels": labels, "uid": name, "resourceVersion": "1"},
            "status": {"phase": "Running", "conditions": [{"type": "Ready", "status": str(ready)}]}}


class OfflineOps(ops.Ops):
    def run(self, *args):
        if args[:2] == ("get", "namespace"):
            return {"metadata": {"uid": "v2"}}
        raise AssertionError(args)


class Tests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.args = SimpleNamespace(release="example", pool="durable", namespace="test", namespace_uid="v2", context="test",
                                    action="limits", apply=False,
                                    timeout=1, save=Path(tmp.name) / "snapshot", values=["executorConcurrency=512"])
        self.o = OfflineOps(self.args)
        self.cm = {"metadata": {"uid": "cm", "resourceVersion": "42", "name": "cm"}}
        self.limits = dict.fromkeys(ops.FIELDS, 20)
        self.shards = {"a": True, "b": False}
        self.cm["data"] = {"writers.json": json.dumps(self.shards)}
        self.db = dict(pool=20, members=2, node_min=20, node_max=20, worker_min=20, worker_max=20)
        self.o.config = Mock(return_value=(self.cm, self.limits, self.shards))
        silence = patch.object(ops, "show")
        silence.start()
        self.addCleanup(silence.stop)

    def test_static_rollout(self):
        def resource(kind, name):
            role = name.split("-")[-1]
            env = [{"name": "BUILDCTL_DURABLE_SHARDS", "value": '{"a":"http://shard-a"}'},
                   {"name": "BUILDCTL_DURABLE_WRITE_SHARDS", "value": "a"}]
            return {"metadata": {"generation": 2},
                    "spec": {"replicas": 1, "template": {"spec": {"containers": [{"name": role, "env": env}]}}},
                    "status": {"replicas": 1, "observedGeneration": 2, "readyReplicas": 1, "updatedReplicas": 1}}

        self.o.get = Mock(side_effect=resource)
        directory = self.o.static_directory()
        self.assertTrue(self.o.basic_status(directory))
        self.o.config.assert_not_called()
        self.o.get.assert_called_with("statefulset", "example-durable-shard-a")
        stale = resource("deployment", "example-durable-entry")
        stale["status"]["observedGeneration"] = 1
        self.o.get.side_effect = [stale, stale, stale]
        self.assertFalse(self.o.basic_status(directory))
        other = resource("deployment", "example-durable-executor")
        other["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = '{"a":"http://different"}'
        self.o.get.side_effect = [stale, other]
        with self.assertRaisesRegex(ValueError, "differ"):
            self.o.static_directory()

    def test_dynamic_directory_does_not_fall_back(self):
        def resource(kind, name):
            env = [{"name": "BUILDKIT_SHARD_SERVICE_PREFIX", "value": "example-durable-shard-"},
                   {"name": "BUILDKIT_LIMITS_CONFIGMAP", "value": self.o.cm}]
            container = {"name": name.split("-")[-1], "env": env}
            return {"spec": {"template": {"spec": {"containers": [container]}}}}

        self.o.get = Mock(side_effect=resource)
        self.assertIsNone(self.o.static_directory())

    def test_identity(self):
        self.args.namespace_uid = "other"
        with self.assertRaisesRegex(ValueError, "UID"):
            OfflineOps(self.args)

    def test_apply_rollback(self):
        self.o.run = Mock(return_value=self.cm)
        self.o.verify = Mock(return_value=True)
        self.o.change()
        self.o.run.assert_not_called()
        self.assertFalse(self.args.save.exists())
        self.args.apply = True
        self.o.change()
        change = json.loads(self.o.run.call_args.args[5])
        self.assertEqual([op["value"] for op in change[:2]], ["cm", "42"])
        self.assertEqual(change[-1]["path"], "/data/limits.json")
        after = json.loads(change[-1]["value"])
        self.assertEqual(after["executorConcurrency"], 512)
        self.args.action, self.args.file = "rollback", self.args.save
        self.args.save = self.args.save.with_name("undo")
        with self.assertRaisesRegex(ValueError, "later edits"):
            self.o.change()
        self.o.config.return_value = self.cm, after, self.shards
        self.o.change()
        undo = json.loads(self.o.run.call_args.args[5])[-1]
        self.assertEqual(json.loads(undo["value"]), self.limits)

    def test_protect_last_writer_and_missing_readers(self):
        self.args.action, self.args.id, self.args.apply = "write-off", "a", True
        with self.assertRaisesRegex(ValueError, "invalid shard"):
            self.o.change()
        self.args.action, self.args.id = "write-on", "b"
        self.o.verify = Mock(return_value=False)
        with self.assertRaisesRegex(ValueError, "verify readers"):
            self.o.change()
        self.assertFalse(self.args.save.exists())

    def test_two_phase_write_and_rollback(self):
        self.args.action, self.args.id, self.args.apply = "write-on", "b", True
        self.o.verify = Mock(return_value=True)
        self.o.patch = Mock(side_effect=lambda _, cm, change: cm)
        self.o.change()
        def paths():
            return [c.args[2]["path"] for c in self.o.patch.call_args_list]
        self.assertEqual(paths(), ["/data/shards.json", "/data/writers.json"])
        self.shards["b"] = True
        self.cm["data"]["writers.json"] = json.dumps(self.shards)
        self.args.action, self.args.file = "rollback", self.args.save
        self.args.save = self.args.save.with_name("undo")
        self.o.change()
        self.assertEqual(paths()[2:], ["/data/writers.json", "/data/shards.json"])

    def test_interrupted_switch(self):
        self.args.action, self.args.id, self.args.apply = "write-off", "b", True
        self.args.timeout = 0
        old = self.cm["data"]["writers.json"]
        self.shards["b"] = True
        self.cm["data"]["writers.json"] = json.dumps(self.shards)
        self.o.verify = Mock(side_effect=[True, False])
        self.o.patch = Mock(return_value=self.cm)
        with self.assertRaisesRegex(ValueError, "timed out"):
            self.o.change()
        self.assertEqual(self.o.patch.call_count, 1)
        self.assertEqual(self.o.patch.call_args.args[2]["path"], "/data/writers.json")
        self.cm["data"]["writers.json"] = old
        self.args.save = self.args.save.with_name("retry")
        self.args.timeout = 1
        self.o.verify = Mock(return_value=True)
        self.o.change()
        self.assertEqual(self.o.patch.call_count, 2)
        self.assertEqual(self.o.patch.call_args.args[2]["path"], "/data/shards.json")

    def test_worker_guard(self):
        self.args.action, self.args.pod, self.args.apply = "drain", "w", True
        w = pod("w", "worker")
        self.o.get = Mock(return_value=w)
        self.o.pods = Mock(return_value=[w])
        with self.assertRaisesRegex(ValueError, "last ready"):
            self.o.pod()
        self.o.pods.return_value.append(pod("w2", "worker"))
        self.o.verify = Mock(return_value=True)
        state = dict(known=1, memberships=1, active=0, suspects=0, solves=0)
        self.o.query = Mock(side_effect=[state, self.db, dict(state, memberships=0)])
        self.o.patch = Mock()
        self.o.patch.side_effect = lambda *_: w["metadata"]["labels"].update({ops.DRAIN: "true"})
        self.o.pod()
        self.assertEqual(self.o.patch.call_args.args[2]["path"], "/metadata/labels/buildkit-service.io~1drain")
        for k in ("memberships", "active", "suspects", "solves"):
            self.assertFalse(ops.worker_idle(dict(state, memberships=0) | {k: 1}))

    def test_large_worker_drain_resume(self):
        self.args.action, self.args.pod, self.args.apply = "drain", "big", True
        w = pod("big", "worker")
        labels = w["metadata"]["labels"]
        labels["example-pool"] = "large"
        self.o.get = Mock(return_value=w)
        self.o.pods = Mock(return_value=[w, pod("other", "worker")])
        self.o.verify = Mock(return_value=True)
        state = dict(known=1, memberships=1, active=0, suspects=0, solves=0)
        self.o.query = Mock(side_effect=[state, dict(self.db, members=1)])
        self.o.patch = Mock()
        with self.assertRaisesRegex(ValueError, "last registered"):
            self.o.pod()
        self.o.patch.assert_not_called()
        self.o.pods.assert_called_once_with("example-pool in (standard,large),app.kubernetes.io/component=buildkitd")
        self.o.query.side_effect = [state, self.db, dict(state, memberships=0), state]
        self.o.patch.side_effect = lambda *_: labels.update({ops.DRAIN: "true"})
        self.o.pod()
        self.args.action = "resume"
        self.o.patch.side_effect = lambda *_: labels.pop(ops.DRAIN)
        self.o.pod()
        self.assertEqual(self.o.patch.call_args.args[2]["op"], "remove")
        labels["example-pool"] = "unknown"
        with self.assertRaisesRegex(ValueError, "unrecognized"):
            self.o.role(w)

    def test_entry_needs_other_endpoints(self):
        p = pod("e", "entry", False)
        self.o.get = Mock(return_value=p)
        ep = {"targetRef": {"uid": "e"}}
        self.o.run = Mock(return_value={"items": [{"endpoints": [ep]}]})
        self.assertFalse(self.o.detached(p, ("example-durable-entry",)))
        ep["targetRef"]["uid"] = "other"
        self.assertTrue(self.o.detached(p, ("example-durable-entry",)))

    def test_optional_load_balancer(self):
        entry, origin = "example-durable-entry", "example-ga-origin"
        annotations = {}
        self.o.get = Mock(return_value={"metadata": {"annotations": annotations}})
        self.assertEqual(self.o.entry_services(), (entry, origin))
        annotations["durable.buildkit/internal-load-balancer"] = "false"
        self.assertEqual(self.o.entry_services(), (entry,))
        annotations["durable.buildkit/internal-load-balancer"] = "true"
        services = self.o.entry_services()
        p = pod("e", "entry", False)
        self.o.get = Mock(return_value=p)
        self.o.run = Mock(side_effect=[{"items": [{"endpoints": [{"targetRef": {"uid": "other"}}]}]},
                                      {"items": []}])
        self.assertFalse(self.o.detached(p, services))

    def test_custom_pool(self):
        self.args.pool = "custom"
        client = OfflineOps(self.args)
        client.local = Mock(return_value=self.db)
        executor = pod("x", "executor")
        self.assertEqual(client.observe(executor, "pool", "custom"), self.db)
        client.local.assert_called_once_with(executor, "pool", "custom")

    def setup_verify(self):
        self.o.pods = Mock(return_value=[pod("a", "filestore"), pod("b", "filestore"),
                                         pod("e", "entry"), pod("x", "executor")])
        self.o.get = lambda kind, name: self.cm if kind == "cm" else {"spec": {"replicas": 1}}
        self.o.query = Mock(return_value=self.db)
        applied = {"puts": 0, "twoPhaseWrites": True, "limits": self.limits.copy(), "shards": self.shards.copy()}
        def local(p, *cmd):
            if cmd == ("pool", "durable"):
                return self.db
            if self.o.role(p) == "filestore":
                return dict(applied, writable=self.shards[p["metadata"]["name"]])
            return {"applied": applied}
        self.o.local = local
        return applied

    def test_retirement_requires_retired_volume_and_entry_ack(self):
        applied = self.setup_verify()
        self.cm["data"]["retired.json"] = '["b"]'
        self.o.query.return_value = dict(inputs=0, uploads=0, logs=0, gc=0)
        get = self.o.get
        self.o.get = lambda kind, name: {"spec": {"replicas": 0}} if kind == "statefulset" else get(kind, name)
        self.assertFalse(self.o.verify())
        self.o.pods.return_value.pop(1)
        self.assertFalse(self.o.verify())
        applied["retiredShards"] = ["b"]
        self.assertTrue(self.o.verify())
        self.o.query.return_value["gc"] = 1
        self.assertFalse(self.o.verify())
        self.o.query.return_value["gc"] = 0
        self.o.get = get
        self.assertFalse(self.o.verify())
        self.args.action, self.args.id = "write-on", "b"
        with self.assertRaisesRegex(ValueError, "retired"):
            self.o.change()
        for raw in ('["missing"]', '["a"]', '["b","b"]', "null"):
            self.cm["data"]["retired.json"] = raw
            with self.assertRaisesRegex(ValueError, "retired"):
                self.o.verify()

    def test_verify_process_and_database(self):
        applied = self.setup_verify()
        with self.assertRaisesRegex(ValueError, "superseded"):
            self.o.verify("41")
        self.assertTrue(self.o.verify("42"))
        applied["puts"] = 1
        self.assertFalse(self.o.verify())
        applied["puts"] = 0
        applied.pop("twoPhaseWrites")
        self.assertFalse(self.o.verify())
        applied["twoPhaseWrites"] = True
        self.db["node_min"] = 1
        self.assertFalse(self.o.verify())
        self.db["node_min"] = 20
        applied["limits"]["executorConcurrency"] = 1
        self.assertFalse(self.o.verify())


    @patch.object(ops.time, "sleep")
    def test_verify_restarts_entire_snapshot(self, sleep):
        for fail_at in ("status", "pool"):
            with self.subTest(fail_at=fail_at):
                self.setup_verify()
                local = self.o.local
                calls = []
                def replace(p, *cmd):
                    calls.append((p["metadata"]["uid"], cmd[0]))
                    if calls[-1] == ("x", fail_at):
                        new = pod("x", "executor")
                        new["metadata"]["uid"] = "replacement"
                        self.o.pods.return_value = self.o.pods.return_value[:-1] + [new]
                        raise subprocess.CalledProcessError(1, "exec")
                    return local(p, *cmd)
                self.o.local = replace
                self.o.wait_verified()
                self.assertEqual(calls.count(("a", "status")), 2)
                self.assertEqual(calls[-1], ("replacement", "pool"))
        self.assertEqual(sleep.call_count, 2)

    def test_changed_uid_after_successful_read_is_pending(self):
        self.setup_verify()
        original = self.o.pods.return_value
        replacement = pod("a", "filestore")
        replacement["metadata"]["uid"] = "new"
        self.o.pods.side_effect = [original, [replacement] + original[1:]]
        self.assertFalse(self.o.verify("42"))

    def test_late_success_does_not_authorize_next_phase(self):
        with patch.object(ops.time, "monotonic", side_effect=[0, 2]):
            with self.assertRaisesRegex(ValueError, "timed out"):
                ops.wait_for(lambda: True, 1)

    def test_same_uid_exec_failure_is_not_retried(self):
        self.setup_verify()
        self.o.local = Mock(side_effect=subprocess.CalledProcessError(1, "exec"))
        with self.assertRaises(subprocess.CalledProcessError):
            self.o.wait_verified()
        self.o.local.assert_called_once()

    def test_disappearing_pod_and_config_change(self):
        self.setup_verify()
        self.o.pods.side_effect = [self.o.pods.return_value, []]
        self.o.local = Mock(side_effect=subprocess.CalledProcessError(1, "exec"))
        get = self.o.get
        self.o.get = lambda kind, name: ({"metadata": {"uid": "cm", "resourceVersion": "43"}}
                                         if kind == "cm" else get(kind, name))
        with self.assertRaisesRegex(ValueError, "configuration changed"):
            self.o.wait_verified()

    @patch.object(ops.time, "sleep")
    def test_no_executor_exhausts_budget_without_replaying_patch(self, sleep):
        self.setup_verify()
        self.o.pods.return_value.pop()
        self.args.apply = True
        self.o.patch = Mock(return_value=self.cm)
        with patch.object(ops.time, "monotonic", side_effect=[0, 0.25, 1]):
            with self.assertRaisesRegex(ValueError, "timed out"):
                self.o.change()
        sleep.assert_called_once_with(0.75)
        self.o.patch.assert_called_once()

    def test_drain_failure_never_follows_new_uid(self):
        self.args.action, self.args.pod, self.args.apply = "drain", "x", True
        current = pod("x", "executor")
        self.o.get = Mock(return_value=current)
        self.o.pods = Mock(return_value=[current, pod("x2", "executor")])
        self.o.local = Mock(side_effect=subprocess.CalledProcessError(1, "exec"))
        with self.assertRaises(subprocess.CalledProcessError):
            self.o.pod()
        self.o.local.assert_called_once_with(current, "drain")


if __name__ == "__main__":
    unittest.main()
