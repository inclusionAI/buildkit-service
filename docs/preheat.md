# Dragonfly preheating

Use [preheat.sh](../preheat/preheat.sh) to submit a Kubernetes Job that requests image preheating from a Dragonfly scheduler. Verify the kubectl context, namespace, job image, scheduler address and registry access first. Preheating consumes network and cache capacity.

The Job installs grpcurl at runtime and needs access to package repositories and GitHub. The script embeds supplied registry credentials in the Job environment. Anyone able to read the Job can see them. The example uses anonymous registry access.

Prepare one image reference per line in `images.txt`. Blank lines and lines beginning with `#` are ignored.

```bash
bash preheat/preheat.sh --help
bash preheat/preheat.sh --namespace "${NAMESPACE:?}" --image-list images.txt \
  --scheduler-addr "${SCHEDULER_ADDR:?}"
```

Submission returns before the Job completes. Use the generated name printed by the script and check the final `Done` summary for the expected count and zero failures before TTL cleanup.

```bash
kubectl -n "${NAMESPACE:?}" logs -f "job/${JOB_NAME:?}"
kubectl -n "$NAMESPACE" get job "$JOB_NAME"
```
