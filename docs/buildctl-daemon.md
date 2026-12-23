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

## Track the result

For an authenticated endpoint, set `BUILDS_URL` to the full collection URL and use the returned `id`.

```bash
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "${BUILDS_URL:?}/${ID:?}"
curl -fsS -H "Authorization: Bearer ${BUILDCTL_TOKEN:?}" "$BUILDS_URL/$ID/logs?tail_bytes=8192"
```

- GET the collection to list jobs. Check `status` on the individual job. Poll while `queued` or `running`. Terminal states are `succeeded`, `failed` and `canceled`. Logs can lag status.
- DELETE the job or POST to its `/cancel` endpoint to request cancellation. A registry write may already have completed.
- `image` is the requested reference. Standalone routing chooses `routed_target` before queueing. For a routed durable build, the asynchronous 202 leaves this field empty. Poll by ID until the executor pins the target before the first Solve. Retries reuse it.
- Where configured, `HEAD /v1/images?image=<encoded-ref>` checks the manifest. A 200 indicates presence, 404 absence and 502 an upstream error. The V2 alias covers build routes only.

See [durable execution](distributed-daemon.md) and [diagnostics](observability.md).
