"""Check durable Helm manifests offline with synthetic images and a small worker pool."""
import json
from pathlib import Path
import subprocess

import yaml

ROOT = Path(__file__).resolve().parents[2]
NAME = "example"
BASE = NAME + "-durable-"


def render(*overrides, error=None):
    cmd = ["helm", "template", NAME, "chart", "-n", NAME, "-f", "chart/tests/durable-values.yaml"]
    for index, key in enumerate(("workerImage", "durableExecution.entry.image",
                                 "durableExecution.executor.image", "durableExecution.filestoreImage")):
        cmd.extend(["--set", f"{key}=example.invalid/test@sha256:{str(index) * 64}"])
    for setting in overrides:
        cmd.extend(["--set", "durableExecution." + setting])
    result = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    if error:
        assert result.returncode and error in result.stderr, result.stderr
        return
    assert not result.returncode, result.stderr
    objects = {}
    for obj in filter(None, yaml.safe_load_all(result.stdout)):
        key = obj["kind"], obj["metadata"]["name"]
        assert key not in objects and key[0] != "Secret", key
        assert obj["metadata"].get("namespace", NAME) == NAME
        objects[key] = obj
    return objects


def check():
    docs = render()
    limits = "ConfigMap", BASE + "limits"
    live = json.loads(docs[limits]["data"]["limits.json"])
    assert live["poolConcurrency"] == 8
    assert live["executorConcurrency"] == live["exportConcurrency"] == 4
    custom = render("defaultMode=custom", "modes.custom.concurrency=2", "pool=example-pool",
                    "executor.publishTagPrefix=release-")
    for role in ("entry", "executor"):
        flags = custom["Deployment", BASE + role]["spec"]["template"]["spec"]["containers"][0]["args"]
        assert flags.count("--executor-publish-repository=registry.example.com/team") == 1
        assert flags.count("--executor-publish-tag-prefix=release-") == 1
        assert "--default-mode=custom" in flags
        modes = json.loads(next(f.split("=", 1)[1] for f in flags if f.startswith("--modes-json=")))
        assert modes == {"custom": {"concurrency": 2}}
    assert "--executor-pool=example-pool" in flags
    render("modes.custom.concurrency=2", error="defaultMode")
    private = render("entry.internalLoadBalancer=false")
    assert ("Service", NAME + "-ga-origin") not in private
    for objects, expected in ((private, "false"), (docs, "true")):
        annotations = objects["Deployment", BASE + "entry"]["metadata"]["annotations"]
        assert annotations["durable.buildkit/internal-load-balancer"] == expected
    ids = [f"filestore.shards[{i}].id={name}" for i, name in enumerate("abc")]
    off = render(*ids, "filestore.shards[2].writable=false")
    assert [k for k in docs if docs[k] != off[k]] == [limits]
    assert json.loads(off[limits]["data"]["shards.json"]) == {"a": True, "b": True, "c": False}
    for manifest in (docs, off):
        assert manifest[limits]["data"]["writers.json"] == manifest[limits]["data"]["shards.json"]
    retired = render(*ids, "filestore.shards[2].writable=false", "filestore.shards[2].retired=true")
    assert json.loads(retired[limits]["data"]["retired.json"]) == ["c"]
    assert retired[limits]["data"]["writers.json"] == off[limits]["data"]["writers.json"]
    assert ("PersistentVolumeClaim", BASE + "shard-c") not in retired
    assert retired["StatefulSet", BASE + "shard-c"]["spec"]["replicas"] == 0
    assert retired["StatefulSet", BASE + "shard-b"] == docs["StatefulSet", BASE + "shard-b"]
    assert retired["Deployment", BASE + "executor"] == docs["Deployment", BASE + "executor"]
    env = retired["Deployment", BASE + "entry"]["spec"]["template"]["spec"]["containers"][0]["env"]
    source = next(v["valueFrom"] for v in env if v["name"] == "BUILDCTL_DURABLE_RETIRED_SHARDS")
    assert source["configMapKeyRef"] == {"name": limits[1], "key": "retired.json"}
    render(*ids, "filestore.shards[2].retired=true", error="retired shard requires")
    render(*ids, "filestore.shards[2].retired=bad", error="retired must be a boolean")
    expanded = render(*ids, "filestore.shards[3].id=d", "filestore.shards[3].writable=false")
    assert [k for k in docs if docs[k] != expanded[k]] == [limits]
    assert len(expanded) == len(docs) + 3 and json.loads(expanded[limits]["data"]["shards.json"])["d"] is False
    render(*ids, "filestore.shards[1].writable=invalid", error="writable must be a boolean")
    render(*ids, *(f"filestore.shards[{i}].writable=false" for i in range(3)), error="writable shard")
    changed = render("liveLimits.limits.executorConcurrency=3")
    assert changed.keys() == docs.keys()
    assert [k for k in docs if docs[k] != changed[k]] == [limits]
    assert json.loads(changed[limits]["data"]["limits.json"])["executorConcurrency"] == 3
    assert docs["Role", BASE + "discovery"]["rules"][0] == {
        "apiGroups": [""], "resources": ["configmaps"], "resourceNames": [limits[1]], "verbs": ["get"]}
    rules = docs["Role", BASE + "discovery"]["rules"]
    assert {"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get"],
            "resourceNames": ["worker-standard", "worker-large"]} in rules
    assert {"apiGroups": ["apps"], "resources": ["replicasets"], "verbs": ["get"]} in rules
    origin = docs["Service", NAME + "-ga-origin"]
    assert origin["metadata"]["annotations"]["example.com/network"] == "private"
    assert origin["spec"]["type"] == "LoadBalancer"
    assert origin["spec"]["ports"] == [{"name": "http", "port": 80, "targetPort": 8080}]
    worker = docs["Deployment", "worker-standard"]["spec"]
    assert worker["replicas"] == 2
    assert worker["selector"]["matchLabels"] == {"example-pool": "standard"}
    assert worker["template"]["spec"]["nodeSelector"] == {"example.com/role": "worker"}
    large = docs["Deployment", "worker-large"]["spec"]
    assert large["replicas"] == 1
    taint = {"key": "example.com/size", "value": "large", "effect": "NoSchedule"}
    assert taint in large["template"]["spec"]["tolerations"]
    assert taint not in worker["template"]["spec"].get("tolerations", [])
    assert large["selector"]["matchLabels"] == {"example-pool": "large"}
    assert large["template"]["spec"]["nodeSelector"]["example.com/size"] == "large"
    assert large["template"]["spec"]["topologySpreadConstraints"][0]["labelSelector"] == large["selector"]
    assert worker["template"]["spec"]["containers"][0]["image"].endswith("0" * 64)
    for index, role in enumerate(("entry", "executor", "shard-a", "shard-b", "shard-c"), 1):
        name = BASE + role
        shard = role.startswith("shard")
        spec = docs["StatefulSet" if shard else "Deployment", name]["spec"]
        assert spec["replicas"] == (1 if shard else 2)
        pod = spec["template"]["spec"]
        c = pod["containers"][0]
        assert c["image"].endswith(str(min(index, 3)) * 64)
        assert any(v.get("configMap", {}).get("name") == limits[1] for v in pod["volumes"])
        assert any(v["mountPath"] == "/etc/buildkit-limits" and "subPath" not in v for v in c["volumeMounts"])
        env = {v["name"]: v for v in c["env"]}
        if shard:
            assert env["BUILDKIT_LIVE_SHARD_ID"]["value"] == role[-1]
        else:
            assert env["BUILDKIT_OPS_UID"]["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.uid"
            assert env["BUILDKIT_SHARD_SERVICE_PREFIX"]["value"] == BASE + "shard-"
            assert ".maintenance" in c["readinessProbe"]["exec"]["command"][-1]
            assert ".maintenance" not in c["livenessProbe"]["exec"]["command"][-1]
        flags = c["args"]
        if not shard:
            assert f"--max-concurrency={live['poolConcurrency']}" in flags
            assert not any(f.startswith("--executor-publish-tag-prefix=") for f in flags)
            modes = json.loads(next(x.split("=", 1)[1] for x in flags if x.startswith("--modes-json=")))
            assert "--default-mode=default_mode" in flags
            assert modes == {"default_mode": {"concurrency": live["poolConcurrency"]}}
        if role == "executor":
            assert f"--executor-concurrency={live['executorConcurrency']}" in flags
            assert f"--executor-export-concurrency={live['exportConcurrency']}" in flags
        if shard:
            assert "-max-object-bytes=134217728" in flags and "-inflight-bytes=268435456" in flags
            assert docs["PersistentVolumeClaim", name]["spec"]["resources"]["requests"]["storage"] == "1Gi"
        elif role == "entry":
            assert origin["spec"]["selector"] == spec["selector"]["matchLabels"]
            assert "--durable-max-build-time=2h" in flags
            assert all(v["name"] != "registry" for v in pod["volumes"])
        else:
            assert "--worker-deployment=worker-standard,worker-large" in flags
            assert "--executor-direct-push" in flags and "--executor-direct-reuse" in flags
            assert not any(x.startswith("--executor-publication-concurrency") for x in flags)
            assert "--worker-pod-selector=example-pool in (standard,large),app.kubernetes.io/component=buildkitd" in flags
            assert "--publication-docker-config=/registry" in flags
            assert spec["strategy"]["rollingUpdate"] == {"maxSurge": 0, "maxUnavailable": 1}
    rollback = render("executor.directReuse=false")
    executor = "Deployment", BASE + "executor"
    assert {k for k in docs if docs[k] != rollback[k]} == {executor}
    args = rollback[executor]["spec"]["template"]["spec"]["containers"][0]["args"]
    assert "--executor-direct-push" in args and "--executor-direct-reuse" not in args
    render("executor.directPush=false", error="directReuse requires")
    render("entry.image=example.invalid/test:latest", error="pinned by digest")
    render("filestore.inflightBytes=10", error="must be >=")
    render("filestore.maxObjectBytes=-1", error="positive int64")
    render("executor.publishRepositories=unknown.example.org/team", error="missing from registry-check-host-rules")
    routes = ("acrRoutingTargets[0]=one.example.org/team", "acrRoutingTargets[1]=two.example.org/team",
              "modes.default_mode.concurrency=2", "modes.default_mode.routingEnabled=true")
    render(*routes, "executor.publishRepositories=one.example.org/team/app", error="every routing target")
    render(*routes, r"executor.publishRepositories=one.example.org/team/app\,two.example.org/team/other",
           error="every routing target")
    render(*routes, "executor.publishRepositories=*")
    render(*routes, "executor.publishRepositories=")
    render("modes.default_mode.concurrency=9", error="exceeds max concurrency")
    render("modes.default_mode.concurrency=0", error="positive integer")
    render("modes.default_mode.concurrency=1", "modes.default_mode.routingEnabled=true", error="acrRoutingTargets")
    render(routes[0], "acrRoutingTargets[1]=https://two.example.org/team", error="invalid registry routing prefix")
    render("modes.default_mode.concurrency=1", "modes.default_mode.unknown=1", error="unknown setting")
    render(routes[0], error="2 to 32")
    render(routes[0], "acrRoutingTargets[1]=one.example.org/team/", error="duplicate registry")
    render(*(f"acrRoutingTargets[{i}]=registry{i}.example.org" for i in range(33)), error="2 to 32")
    render("filestore.minFreeBytes=-1", error="nonnegative int64")
    render("filestore.minFreeBytes=1073741824", error="leave more than 8 MiB")
    render(*ids, "filestore.shards[1].size=64Mi", error="leave more than 8 MiB")
    for objects, reserve in ((docs, 67108864), (render("filestore.minFreeBytes=0"), 0)):
        args = objects["StatefulSet", BASE + "shard-a"]["spec"]["template"]["spec"]["containers"][0]["args"]
        assert f"-min-free-bytes={reserve}" in args
    routed = render(*routes, "registryTokenHosts[0]=auth.example.org",
                    r"executor.publishRepositories=one.example.org/team/app\,two.example.org/team/app")
    for role in ("entry", "executor"):
        flags = routed["Deployment", BASE + role]["spec"]["template"]["spec"]["containers"][0]["args"]
        assert any(f.startswith("--acr-routing-targets-json=") for f in flags)
        rules = next(f for f in flags if f.startswith("--registry-check-host-rules="))
        for host in ("one.example.org", "two.example.org"):
            assert f"{host}={host}|auth.example.org" in rules
    promotion = ("executor.directPush=false", "executor.directReuse=false")
    custom = render(*promotion, "executor.publicationConcurrency=3")
    assert "--executor-publication-concurrency=3" in custom[executor]["spec"]["template"]["spec"]["containers"][0]["args"]
    render(*promotion, "executor.publicationConcurrency=0", error="publicationConcurrency")
    print(f"Durable chart OK ({len(docs)} objects)")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O")
    check()
