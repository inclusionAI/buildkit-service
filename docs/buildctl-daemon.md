# Build HTTP API

English · [简体中文](zh-CN/buildctl-daemon.md) · [Local example](../README.md#quick-start)

Use `/v1/builds` or, on a durable entry, `/v2/builds`. Keep the same base URL for the lifetime of a job. When authentication is enabled, send `Authorization: Bearer <token>` over HTTPS. Never put credentials in the URL.

## Configure the standalone Helm deployment

Create a Secret with a nonempty `token` key in the daemon namespace and set `buildctlDaemon.auth.existingSecret` to its name. The default reference is `<daemon-name>-token`. The canary uses the same Secret unless you set `buildctlDaemonCanary.tokenSecretName`. An explicitly empty `--auth-token` stops startup. Omit the flag only for unauthenticated use.

When moving from a Helm-managed token, create the replacement Secret under a different name before upgrading and restart the affected Pods after rotation. For a Helm-managed Secret, inject `buildctlDaemon.auth.token` at install time and leave `existingSecret` unset. Helm stores supplied values in its release history. See [durable builds](distributed-daemon.md) for the separate durable credentials.

## Submit a context

POST multipart form data. Use one ZIP with a Dockerfile at the root or inside a single top-level directory. Use a dedicated tag for each independent output.

| Field | Behavior |
| --- | --- |
| `file`, `image` | Required ZIP. The image reference overrides `target` in the context's `metadata.json`. Supply at least one image reference. |
| `image_type`, `push` | Helm defaults to `oci` via `BUILDCTL_DAEMON_DEFAULT_IMAGE_TYPE`. An unset variable retains `nydus`. Explicit `oci`, `nydus` or `both` takes precedence. Nydus appends `_nydus_v3`. Push defaults to true. With false the exporter runs without publishing. |
| `sync`, `mode` | Set `sync=true` to wait for a terminal response. Otherwise expect 202. Omitting `mode` selects the configured default (`default_mode` out of the box). |
| `timeout_seconds`, `retry`, `retry-interval` | Task timeout, additional attempts and interval in seconds. Retry defaults to 3, interval to 10. Zero retries disables build-level retries. |
| `target`, `no_cache`, `build_arg.NAME` | Dockerfile stage, frontend cache bypass and build argument. Keep secrets out of build arguments. |

### Dockerfile heredocs

Both entry types rewrite a standalone `RUN cat > /file <<'EOF'` or `RUN cat <<'EOF' > /file` as a native `COPY` heredoc. Use a literal file path. Shell chains, pipes, append redirects and variable destinations can change meaning during a rewrite. For these unsupported forms the entry returns HTTP 400 with the original line number before queueing the build.

Prefer `COPY <<'EOF' /file` with a separate `RUN chmod` instruction if needed. Native `COPY`, `ADD` and `RUN <<EOF` heredocs pass through unchanged. The durable entry validates the original Dockerfile and the executor rewrites its working copy, retaining the original source digest for routing.

With an explicit interpreter such as `SHELL ["python3", "-c"]`, the preprocessor leaves `RUN print(1<<3)` unchanged. It follows literal references to earlier named stages and resumes shell handling after a switch to a recognized shell such as `/bin/sh`. It cannot infer an external base image's configured interpreter.

### Select a build mode

Omit `mode` to follow the deployment default. The default configuration keeps the requested image as `routed_target`. Each mode's `routingEnabled` setting controls registry selection. Unknown mode names return HTTP 400.

Choose any valid name under `buildctlDaemon`, `buildctlDaemonCanary` or `durableExecution`. If `modes` is nonempty, include the configured `defaultMode`. Preserve existing names during upgrades so clients and pending jobs continue to resolve. The standalone daemon creates a queue for each configured mode.

```yaml
buildctlDaemon:
  defaultMode: standard
  modes:
    standard:
      concurrency: 2
    cached:
      concurrency: 4
      schedulingPolicy: base_image
```

`schedulingPolicy` selects standalone worker affinity. The default `context` uses the complete source context. `base_image` groups builds by Dockerfile base images, falling back to context for unresolved bases and the tagged `sharedBaseImage` exception (`BUILDCTL_DAEMON_SHARED_BASE_IMAGE`). Registry routing remains independent. Durable execution shares executor capacity across modes and does not apply standalone affinity.

### Choose how to wait

- The default asynchronous request returns HTTP 202 with an `id` on acceptance. Save the collection URL and ID. If you lose the response, check the collection before submitting again. A second POST can create a second job.
- With `sync=true`, a completed wait returns HTTP 200. Check `status` even then. Disconnecting can cancel unfinished work. Use asynchronous submission if the build must outlive the connection.
- Send each option once in the form. Query and form precedence differs between implementations. Set `push=false` explicitly when a durable entry has no publication repository.

## Convert a tagged image to Nydus

Use `POST /v2/conversions` on a durable entry. This endpoint accepts an existing image without a ZIP. There is no `/v1/conversions` route. To produce both formats from a new build context, use `image_type=both` on the builds collection.

Set `BASE_URL` to the service root without a version suffix. Replace the example with a **dedicated immutable source tag** in an allowed repository.

```bash
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" \
  -H 'Content-Type: application/json' \
  --data '{"image":"registry.example.com/team/app:v1","image_type":"nydus"}' \
  "${BASE_URL:?}/v2/conversions"
```

The JSON body is limited to 4 KiB and accepts exactly `image` and `image_type`. Use a fully qualified source with an explicit tag or SHA-256 digest and `image_type` set to `nydus`. Combined tag and digest references, existing `_nydus_v3` source tags, custom destinations and build options are rejected. The example produces `registry.example.com/team/app:v1_nydus_v3` in the same repository. Publication must be enabled and the default mode must have routing disabled.

For a digest input, submit `registry.example.com/team/app@sha256:<64 hex digits>`. The executor verifies the source manifest and publishes an untagged RAFS v5 manifest by digest in the same repository. Its `subject` points to the source and its `artifactType` is `application/vnd.akernel.nydus.v1`. Native OCI 1.1 Referrers support is required. The first verified match satisfies the request, even if another conversion published it. Incomplete lookups and listings with only invalid Nydus candidates block publication.

The entry rejects invalid fields with 400, disallowed registry or destination policies with 403, oversized bodies with 413 and unsupported content types with 415. A routed default mode returns 503. A new submission can retire an expired conversion even when the original scope is offline. While an earlier PUT is still awaiting confirmation, submissions after the deadline receive 503 with `Retry-After` for up to 45 seconds.

HTTP 202 returns a build ID for a new conversion or an active conversion owned by this entry scope. If a different scope already owns the active conversion, the response is HTTP 202 with `{"accepted":true}` and no ID. When an ID is present, poll `GET /v2/builds/{id}` and read `GET /v2/builds/{id}/logs`. The executor checks the manifest and image configuration after acceptance, with a 4 MiB limit per metadata response. It requires one OCI or Docker image and rejects indexes, artifacts, Nydus sources and images with `ONBUILD` instructions. A new output carries the label `io.akernel.nydus.source-digest`.

For tag inputs, a valid manifest or index already present at the destination counts as a successful skip. A skip does not verify the image format or match the current source digest. Only an explicit registry `MANIFEST_UNKNOWN` allows a new output. Use a fresh source tag for each version and reserve its matching destination for this conversion. See [durable execution](distributed-daemon.md) for recovery, concurrent writers and rollout order.

## Track the result

For an authenticated endpoint, set `BUILDS_URL` to the full collection URL and use the returned `id`.

```bash
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "${BUILDS_URL:?}/${ID:?}"
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "$BUILDS_URL/$ID/logs?tail_bytes=8192"
```

- GET the collection to list jobs. Check `status` on the individual job. Poll while `queued` or `running`. Terminal states are `succeeded`, `failed` and `canceled`. Logs can lag status.
- DELETE the job or POST to its `/cancel` endpoint to request cancellation. A registry write may already have completed.
- `image` is the requested reference. Standalone routing chooses `routed_target` before queueing. For a routed durable build, the asynchronous 202 leaves this field empty. Poll by ID until the executor pins the target before the first Solve. Retries reuse it.
- `GET /healthz` checks process liveness. For durable intake readiness, use the authenticated `GET /v2/intake-ready` (also available under V1). A ready entry can still reject a subsequent submission. On 503, check `X-Buildkit-Admission` and `Retry-After` if present.
- On a durable entry use `HEAD /v2/images?image=<encoded-ref>` to check a tag. Both entry types also support `HEAD /v1/images`. A 200 confirms presence only. Check `Docker-Content-Digest` when available. A 404 indicates a missing manifest on a configured route, 403 a disallowed registry and 502 an upstream error. Check that your gateway forwards the image route before interpreting a 404.

See [durable execution](distributed-daemon.md) and [diagnostics](observability.md).
