"""Render the public quick starts without site overrides or a cluster."""
from pathlib import Path
import subprocess

import yaml

ROOT = Path(__file__).resolve().parents[2]
IMAGE = "example.invalid/builds:v1"


def render(*args):
    result = subprocess.check_output(
        ["helm", "template", "builds", "chart", "-n", "sandbox",
         "--set-string", f"image={IMAGE}", *args], cwd=ROOT, text=True)
    objects = {}
    for resource in filter(None, yaml.safe_load_all(result)):
        key = resource["kind"], resource["metadata"]["name"]
        assert resource["metadata"]["namespace"] == "sandbox"
        assert key not in objects and key[0] != "Secret"
        if key[0] == "Service":
            assert resource["spec"].get("type", "ClusterIP") == "ClusterIP"
        objects[key] = resource
    return objects


def container(objects, name, kind="Deployment"):
    spec = objects[kind, name]["spec"]["template"]["spec"]
    assert not spec.get("nodeSelector")
    c = spec["containers"][0]
    assert c["image"] == IMAGE
    return c


def check():
    standalone = render("--set-string", "buildctlDaemon.auth.existingSecret=demo-token")
    daemon = "buildkit-service-buildctl-daemon"
    entry = container(standalone, daemon)
    for objects in (standalone, render()):
        worker = objects["Deployment", "buildkit-service"]["spec"]["template"]["spec"]["containers"][0]
        assert worker["image"] == "moby/buildkit:v0.35.2"
        assert worker["command"][0] == "buildkitd"
    env = {e["name"]: e for e in entry["env"]}
    assert env["BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE"]["value"] == "oci"
    assert env["BUILDCTL_DAEMON_TOKEN"]["valueFrom"]["secretKeyRef"] == {"name": "demo-token", "key": "token"}
    assert "tcp://buildkit-service.sandbox.svc:9094" in entry["args"]
    rules = "docker.io=docker.io|registry-1.docker.io|auth.docker.io"
    assert rules in entry["args"]
    custom = render("--set-string", "registryCheckExtraHosts[0]=*.example.invalid")
    assert rules + "|*.example.invalid" in container(custom, daemon)["args"]
    explicit = render("--set-json", 'buildctlDaemon.registryCheckHostRules={"local":["local","auth.local"]}')
    flags = container(explicit, daemon)["args"]
    assert flags[flags.index("--registry-check-host-rules") + 1] == "local=local|auth.local"
    private = render("--set", "buildctlDaemon.publicService.enabled=true,buildctlDaemon.publicService.type=ClusterIP",
                     "--set", "buildctlDaemonCanary.enabled=true,buildctlDaemonCanary.replicas=0",
                     "--set-string", f"buildctlDaemonCanary.image={IMAGE}",
                     "--set", "buildctlDaemonCanary.publicService.enabled=true,buildctlDaemonCanary.publicService.type=ClusterIP")
    for name in ("buildctl-daemon-public", "buildctl-daemon-canary-public"):
        assert "externalTrafficPolicy" not in private["Service", name]["spec"]
    assert private["Deployment", daemon + "-canary"]["spec"]["replicas"] == 0
    args = ["-f", "deploy/durable.yaml", "--set-string",
            f"durableExecution.daemonImage={IMAGE},durableExecution.filestoreImage={IMAGE}"]
    missing = subprocess.run(["helm", "template", "builds", "chart", *args], cwd=ROOT,
                             capture_output=True, text=True)
    assert missing.returncode and "durableExecution.secretName is required" in missing.stderr
    durable = render(*args, "--set-string", "durableExecution.secretName=custom-credentials")
    assert ("Deployment", daemon) not in durable
    assert durable["Deployment", "buildkit-service"]["spec"]["selector"]["matchLabels"] == {"buildkit-worker": "durable"}
    worker = durable["Deployment", "buildkit-service"]["spec"]["template"]["spec"]["containers"][0]
    assert worker["image"] == "moby/buildkit:v0.35.2"
    executor = container(durable, "builds-durable-executor")
    assert "--worker-pod-selector=buildkit-worker=durable,app.kubernetes.io/component=buildkitd" in executor["args"]
    for role in ("entry", "executor"):
        c = container(durable, f"builds-durable-{role}")
        assert f"--registry-check-host-rules={rules}" in c["args"]
        assert "--max-concurrency=2" in c["args"]
        assert all(e["valueFrom"]["secretKeyRef"]["name"] == "custom-credentials"
                   for e in c["env"] if "valueFrom" in e)
    shard = "builds-durable-shard-a"
    store = container(durable, shard, "StatefulSet")
    assert any(e.get("valueFrom", {}).get("secretKeyRef") ==
               {"name": "custom-credentials", "key": "shard-token"} for e in store["env"])
    pvc = durable["PersistentVolumeClaim", shard]["spec"]
    assert "storageClassName" not in pvc and pvc["resources"]["requests"]["storage"] == "4Gi"
    print("Portable standalone and durable profiles OK")


if __name__ == "__main__":
    check()
