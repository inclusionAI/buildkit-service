#!/usr/bin/env python3
"""Durable build maintenance. Mutations need --apply and the expected namespace UID."""
import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

FIELDS = {k + "Concurrency" for k in ("pool", "upload", "executor", "export", "publication", "worker", "node", "shard")}
DRAIN = "buildkit-service.io/drain"
ROLE = "durable.buildkit/role"
INSTANCE = "durable.buildkit/instance"
SHARD = "durable.buildkit/shard"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def show(value):
    print(json.dumps(value, ensure_ascii=False, sort_keys=True), flush=True)


def validate(limits, shards):
    require(set(limits) == FIELDS and all(type(v) is int and 0 < v < 2**31 for v in limits.values()), "invalid limits")
    require(shards and all(re.fullmatch(r"[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", k)
                           and type(v) is bool for k, v in shards.items()) and any(shards.values()), "invalid shard directory")


def ready(p):
    return not p["metadata"].get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True" for c in p.get("status", {}).get("conditions", []))


WORKER_POOLS = ("standard", "large")


def worker_idle(db):
    return db["known"] == 1 and all(db[k] == 0 for k in ("memberships", "active", "suspects", "solves"))


def pool_ok(limits, db):
    return db["pool"] == limits["poolConcurrency"] and db["members"] > 0 and all(
        db[k + "_min"] == db[k + "_max"] == limits[k + "Concurrency"] for k in ("node", "worker"))


def wait_for(test, timeout):
    end = time.monotonic() + timeout
    while True:
        converged = test()
        remaining = end - time.monotonic()
        if converged and remaining >= 0:
            return
        if remaining <= 0:
            break
        time.sleep(min(5, remaining))
        if time.monotonic() >= end:
            break
    raise ValueError("verification timed out before convergence. Check status before resuming or rolling back")


class Ops:
    def __init__(self, args):
        require(args.context.strip() and args.namespace_uid.strip() and args.timeout > 0, "explicit target and positive timeout required")
        self.args = args
        self.release = args.release
        self.pool = args.pool
        require(self.pool.strip(), "empty executor pool")
        self.ns = args.namespace or self.release
        for name in (self.release, self.ns):
            require(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", name), "invalid release or namespace")
        self.cm = self.release + "-durable-limits"
        self.instance_selector = f"{INSTANCE}={self.release}"
        self.worker_label = self.release + "-pool"
        self.identity = self.get("namespace", self.ns)["metadata"]["uid"]
        require(self.identity == args.namespace_uid, "namespace UID mismatch")

    def run(self, *args):
        return json.loads(subprocess.check_output(
            ["kubectl", "--context", self.args.context, "-n", self.ns, "--request-timeout=15s", *args], timeout=25))

    def get(self, kind, name):
        require(re.fullmatch(r"[a-z0-9][a-z0-9.-]*", name), "invalid resource name")
        return self.run("get", kind, name, "-o", "json")

    def role(self, pod):
        labels = pod["metadata"]["labels"]
        if labels.get(self.worker_label) in WORKER_POOLS and labels.get("app.kubernetes.io/component") == "buildkitd":
            return "worker"
        require(labels.get(INSTANCE) == self.release and labels.get(ROLE) in ("entry", "executor", "filestore"),
                "unrecognized Pod for this release")
        return labels[ROLE]

    def pods(self, selector=None):
        return self.run("get", "pods", "-l", selector or self.instance_selector, "-o", "json")["items"]

    def entry_services(self):
        entry = self.release + "-durable-entry"
        deployment = self.get("deployment", entry)
        # Older charts always required both services during drain.
        enabled = deployment["metadata"].get("annotations", {}).get("durable.buildkit/internal-load-balancer", "true")
        require(enabled in ("true", "false"), "invalid internal load balancer setting")
        return (entry, self.release + "-ga-origin") if enabled == "true" else (entry,)

    def detached(self, pod, services):
        meta = pod["metadata"]
        pod = self.get("pod", meta["name"])
        current = pod["metadata"]
        require(current["uid"] == meta["uid"] and not current.get("deletionTimestamp"), "Pod changed")
        if ready(pod):
            return False
        for service in services:
            slices = self.run("get", "endpointslices", "-l", "kubernetes.io/service-name=" + service, "-o", "json")
            serving = [ep for item in slices["items"] for ep in item.get("endpoints", [])
                       if ep.get("conditions", {}).get("ready") is not False]
            if not serving or any(ep.get("targetRef", {}).get("uid") in (None, meta["uid"]) for ep in serving):
                return False
        return True

    def patch(self, kind, obj, change):
        require(self.args.apply, "mutation requires --apply")
        meta = obj["metadata"]
        patch = [{"op": "test", "path": "/metadata/" + k, "value": meta[k]} for k in ("uid", "resourceVersion")]
        return self.run("patch", kind, meta["name"], "--type=json", "-p", json.dumps(patch + [change]), "-o", "json")

    def local(self, p, *cmd):
        meta = p["metadata"]
        r = self.role(p)
        if r == "filestore":
            return self.run("exec", meta["name"], "-c", r, "--", "buildctl-filestore", "maintenance-status")
        require(r in ("entry", "executor"), "wrong control Pod")
        return self.run("exec", meta["name"], "-c", r, "--", "buildctl-daemon", "maintenance", meta["uid"], *cmd)

    def query(self, kind, key):
        executors = [p for p in self.pods() if self.role(p) == "executor" and ready(p)]
        require(executors, "no ready executor for database verification")
        return self.local(executors[0], kind, key)

    def static_directory(self):
        # Select the verification path from the desired deployment. A missing
        # live ConfigMap must never silently downgrade a dynamic check.
        profiles = []
        for role in ("entry", "executor"):
            deployment = self.get("deployment", self.release + "-durable-" + role)
            containers = deployment["spec"]["template"]["spec"]["containers"]
            control = [c for c in containers if c["name"] == role]
            require(len(control) == 1, "missing durable control container")
            env = {e["name"]: e.get("value") for e in control[0]["env"]}
            if "BUILDKIT_SHARD_SERVICE_PREFIX" in env:
                require(env.get("BUILDKIT_LIMITS_CONFIGMAP") == self.cm, "unexpected live limits ConfigMap")
                profiles.append(None)
            else:
                shards = json.loads(env.get("BUILDCTL_DURABLE_SHARDS", "{}"))
                writers = set(env.get("BUILDCTL_DURABLE_WRITE_SHARDS", "").split(","))
                require(isinstance(shards, dict) and shards and writers <= shards.keys()
                        and all(re.fullmatch(r"[a-z0-9][-a-z0-9]*", key) for key in shards),
                        "invalid static shard directory")
                profiles.append((shards, writers, env.get("BUILDKIT_LIMITS_CONFIGMAP")))
        require(profiles[0] == profiles[1], "entry and executor shard configurations differ")
        return profiles[0]

    def basic_status(self, directory):
        require(directory is not None, "deployment changed to dynamic shard routing")
        shards, writers, limits_cm = directory
        prefix = self.release + "-durable-"
        desired = [("deployment", prefix + role) for role in ("entry", "executor")]
        desired.extend(("statefulset", prefix + "shard-" + key) for key in sorted(shards))
        workloads, pending = {}, []
        executor = self.get("deployment", prefix + "executor")
        containers = executor["spec"]["template"]["spec"]["containers"]
        for container in containers:
            if container["name"] == "executor":
                for arg in container.get("args", []):
                    if arg.startswith("--worker-deployment="):
                        desired.extend(("deployment", name) for name in arg.split("=", 1)[1].split(","))
        for kind, name in desired:
            obj = executor if name == prefix + "executor" else self.get(kind, name)
            count, status = obj["spec"]["replicas"], obj.get("status", {})
            workloads[name] = {"desired": count, "ready": status.get("readyReplicas", 0)}
            if (count < 1 or status.get("observedGeneration", 0) != obj["metadata"]["generation"]
                    or any(status.get(key, 0) != count for key in ("replicas", "readyReplicas", "updatedReplicas"))
                    or (kind == "statefulset" and status.get("currentRevision") != status.get("updateRevision"))):
                pending.append(name)
        show(dict(check="kubernetes-rollout", workloads=workloads, writers=sorted(writers),
                  limitsConfigMap=limits_cm, pending=pending))
        return not pending

    def config(self):
        cm = self.get("cm", self.cm)
        limits, shards = (json.loads(cm["data"][k + ".json"]) for k in ("limits", "shards"))
        validate(limits, shards)
        return cm, limits, shards

    @staticmethod
    def writers(cm, limits, shards):
        routing = json.loads(cm["data"]["writers.json"])
        validate(limits, routing)
        require(routing.keys() == shards.keys() and all(not routing[k] or shards[k] for k in routing),
                "writer directory must be a subset of open gates")
        return routing

    @staticmethod
    def retired(cm, shards):
        ids = json.loads(cm["data"].get("retired.json", "[]"))
        require(isinstance(ids, list) and all(isinstance(k, str) and shards.get(k) is False for k in ids)
                and len(set(ids)) == len(ids), "retired shards must be distinct read-only members")
        return ids

    def observe(self, pod, *cmd):
        # Only read-only verification can follow replacements. Never retry a
        # mutation or a failed exec against a still-present UID.
        require(cmd in (("status",), ("pool", self.pool)), "not a verification command")
        try:
            return self.local(pod, *cmd)
        except subprocess.CalledProcessError:
            uid = pod["metadata"]["uid"]
            if any(p["metadata"]["uid"] == uid for p in self.pods()):
                raise
            return None

    def verify(self, expected_version=None, *, transition=False):
        cm, limits, shards = self.config()
        require(expected_version is None or cm["metadata"]["resourceVersion"] == expected_version,
                "configuration superseded after patch")
        pods = self.pods()
        writers = self.writers(cm, limits, shards)
        pending = []
        if not transition and writers != shards:
            pending.append("incomplete shard switch")
        for r in ("entry", "executor"):
            count = self.get("deployment", self.release + "-durable-" + r)["spec"]["replicas"]
            if count < 1 or sum(self.role(p) == r for p in pods) != count:
                pending.append(r)
        observed = [p["metadata"]["labels"][SHARD] for p in pods if self.role(p) == "filestore"]
        retired = self.retired(cm, shards)
        if sorted(observed) != sorted(shards.keys() - set(retired)):
            pending.append("shard membership")
        for shard in retired:
            sts = self.get("statefulset", self.release + "-durable-shard-" + shard)
            if sts["spec"]["replicas"] or sts.get("status", {}).get("replicas", 0):
                pending.append("retired shard still running: " + shard)
            if self.query("shard", shard) != dict(inputs=0, uploads=0, logs=0, gc=0):
                pending.append("retired shard still referenced: " + shard)
        db = self.check_pods(pods, limits, shards, writers, retired, pending)
        current = self.get("cm", self.cm)["metadata"]
        require(all(current[k] == cm["metadata"][k] for k in ("uid", "resourceVersion")),
                "configuration changed while verifying")
        show({"pending": pending, "pool": db})
        return not pending

    def check_pods(self, pods, limits, shards, writers, retired, pending):
        executor = None
        for p in pods:
            meta = p["metadata"]
            if not ready(p) or p["status"]["phase"] != "Running":
                pending.append(meta["name"])
                continue
            state = self.observe(p, "status")
            if state is None:
                pending.append("pod replacement: " + meta["name"])
                return
            if self.role(p) == "executor" and executor is None:
                executor = p
            if self.role(p) == "filestore":
                shard = meta["labels"][SHARD]
                if state["writable"] != shards.get(shard) or (not writers.get(shard) and state.get("puts") != 0):
                    pending.append(meta["name"])
            else:
                state = state["applied"]
                if self.role(p) == "entry" and (state.get("retiredShards") or []) != retired:
                    pending.append("retirement not applied: " + meta["name"])
            expected = shards if self.role(p) == "filestore" else writers
            if not state.get("twoPhaseWrites") or state["limits"] != limits or state["shards"] != expected:
                pending.append(meta["name"])
        if executor is None:
            pending.append("no ready executor")
            return
        db = self.observe(executor, "pool", self.pool)
        if db is None:
            pending.append("executor replacement")
            return
        if not pool_ok(limits, db):
            pending.append("pool")
        current = self.pods()
        if ({p["metadata"]["uid"] for p in current} != {p["metadata"]["uid"] for p in pods}
                or not all(ready(p) for p in current)):
            pending.append("pod replacement or readiness change")
        return db

    def wait_verified(self):
        cm, _, _ = self.config()
        version = cm["metadata"]["resourceVersion"]
        wait_for(lambda: self.verify(version), self.args.timeout)

    def change(self):
        a = self.args
        cm, limits, shards = self.config()
        writers = self.writers(cm, limits, shards)
        switching = [k for k in shards if shards[k] != writers[k]]
        require(len(switching) <= 1, "multiple incomplete switches")
        data = {"limits": limits, "shards": shards}
        if a.action == "rollback":
            with a.file.open("rb") as src:
                raw = src.read(65537)
            require(len(raw) <= 65536, "invalid snapshot size")
            old = json.loads(raw)
            key = old["key"]
            require(old["namespace"] == self.identity and old["uid"] == cm["metadata"]["uid"] and
                    (data[key] == old["after"] or
                     (key == "shards" and writers == old["after"] and shards == old["before"])), "snapshot mismatch or later edits")
            target = old["before"]
        elif a.action == "limits":
            key, target = "limits", limits.copy()
            seen = set()
            for assignment in a.values:
                name, value = assignment.split("=", 1)
                require(name in FIELDS, "unknown limit " + name)
                require(name not in seen, "duplicate limit")
                seen.add(name)
                target[name] = int(value)
        else:
            key, target = "shards", shards.copy()
            require(a.id in target, "add new readers via Helm first")
            target[a.id] = a.action == "write-on"
        if key == "shards":
            require(set(target) == set(shards), "directory rollback cannot remove readers")
            self.retired(cm, target)  # A rollback must not reopen a retired volume.
        validate(target if key == "limits" else limits, target if key == "shards" else shards)
        before = data[key]
        if switching:
            require(key == "shards" and target in (writers, shards) and
                    (a.action == "rollback" or a.id == switching[0]), "finish interrupted shard switch first")
            before = writers if target == shards else shards
        if key == "shards":
            require(sum(before[k] != target[k] for k in before) <= 1, "switch one shard at a time")
        receipt = dict(namespace=self.identity, uid=cm["metadata"]["uid"], key=key, before=before, after=target)
        show(receipt)
        if not a.apply or before == target:
            return
        require(a.save, "--save NEW_FILE required when applying configuration")
        if key == "shards":
            require(self.verify(cm["metadata"]["resourceVersion"], transition=True),
                    "verify readers, writers and gates before switching")
        with a.save.open("x") as out:
            json.dump(receipt, out)
        # Close routing first. On enable open storage first. Always carry
        # the patch response forward for the next UID/resourceVersion test.
        steps = [key]
        if key == "shards":
            steps = ["writers", "shards"] if any(before[k] and not target[k] for k in before) else ["shards", "writers"]
        for index, field in enumerate(steps):
            if (writers if field == "writers" else data[field]) == target:
                continue
            cm = self.patch("cm", cm, {"op": "replace", "path": "/data/" + field + ".json",
                                       "value": json.dumps(target)})
            version = cm["metadata"]["resourceVersion"]
            wait_for(lambda: self.verify(version, transition=index == 0 and len(steps) == 2), a.timeout)

    def pod(self):
        a = self.args
        p = self.get("pod", a.pod)
        r = self.role(p)
        meta = p["metadata"]
        require(r != "filestore" and not meta.get("deletionTimestamp"), "use shard write-off or select a live Pod")
        uid = meta["uid"]
        show({"action": a.action, "pod": a.pod, "role": r, "uid": uid})
        if a.action != "status" and not a.apply:
            return
        if a.action == "drain":
            selector = self.instance_selector
            if r == "worker":
                selector = f"{self.worker_label} in ({','.join(WORKER_POOLS)}),app.kubernetes.io/component=buildkitd"
            require(any(self.role(q) == r and q["metadata"]["uid"] != uid and ready(q) and
                        q["metadata"]["labels"].get(DRAIN) != "true" for q in self.pods(selector)), "last ready replica")
            if r == "worker":
                require(self.verify(), "verify all controllers before changing worker membership")
                db = self.query("worker", uid)
                require(db["known"] == 1, "unregistered worker")
                require(self.query("pool", self.pool)["members"] > int(db["memberships"] > 0), "last registered worker")
            if r == "entry":
                services = self.entry_services()
                self.local(p, "cordon")
                wait_for(lambda: self.detached(p, services), a.timeout)
                time.sleep(8)
        if a.action != "status":
            if r == "worker":
                marked = meta["labels"].get(DRAIN)
                require(marked in (None, "true"), "unexpected drain label")
                if (marked == "true") != (a.action == "drain"):
                    change = {"op": "remove", "path": "/metadata/labels/buildkit-service.io~1drain"}
                    if a.action == "drain":
                        change.update(op="add", value="true")
                    self.patch("pod", p, change)
            else:
                self.local(p, a.action)

        def check():
            state = self.query("worker", uid) if r == "worker" else self.local(p, "status")
            current = self.get("pod", a.pod)
            require(current["metadata"]["uid"] == uid and not current["metadata"].get("deletionTimestamp"), "Pod changed")
            show(state)
            if a.action == "status":
                return True
            if r == "worker":
                marked = current["metadata"]["labels"].get(DRAIN) == "true"
                return (marked and worker_idle(state)) if a.action == "drain" else (
                    not marked and ready(current) and state["memberships"] > 0)
            if a.action == "drain":
                return not ready(current) and state["draining"] and state["replaceable"]
            return ready(current) and not state["draining"]

        wait_for(check, a.timeout)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--pool", default="durable", help="durableExecution.pool in the release values")
    parser.add_argument("--release", required=True, help="Helm release name")
    parser.add_argument("--namespace", help="Kubernetes namespace (defaults to the release name)")
    parser.add_argument("--namespace-uid", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--save", type=Path)
    parser.add_argument("--timeout", type=int, default=300)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("show", "verify"):
        sub.add_parser(name)
    for name in ("status", "drain", "resume"):
        sub.add_parser(name).add_argument("pod")
    for name in ("write-off", "write-on", "references"):
        sub.add_parser(name).add_argument("id")
    sub.add_parser("limits").add_argument("values", nargs="+")
    sub.add_parser("rollback").add_argument("file", type=Path)
    args = parser.parse_args()
    ops = Ops(args)
    directory = ops.static_directory()
    if directory is not None:
        require(args.action in ("show", "verify"),
                "maintenance requires durableExecution.liveLimits.enabled and filestore.liveDirectory")
        if args.action == "show":
            ops.basic_status(directory)
        else:
            wait_for(lambda: ops.basic_status(ops.static_directory()), args.timeout)
        return
    if args.action == "show":
        cm, limits, shards = ops.config()
        show(dict(limits=limits, shards=shards, writers=ops.writers(cm, limits, shards),
                  retired=ops.retired(cm, shards), pool=ops.query("pool", ops.pool)))
    elif args.action == "verify":
        ops.wait_verified()
    elif args.action == "references":
        cm, _, shards = ops.config()
        require(args.id in shards, "unknown shard")
        matching = [p for p in ops.pods() if p["metadata"]["labels"].get(SHARD) == args.id]
        if not matching and args.id in ops.retired(cm, shards):
            show(dict(references=ops.query("shard", args.id), retired=True))
        else:
            require(len(matching) == 1 and ready(matching[0]), "shard unavailable")
            state = ops.local(matching[0], "status")
            show(dict(references=ops.query("shard", args.id), active=state["active"], writable=state["writable"]))
    elif args.action in ("drain", "resume", "status"):
        ops.pod()
    else:
        ops.change()


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
