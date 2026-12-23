# Registry disk-watermark LRU

Use this image for a filesystem pull-through cache. Keep generic file-level janitors disabled on its volumes. The [LRU controller](../chart/images/registry-lru/watermark-lru.patch) manages repository references and shared blobs together.

## Default pressure thresholds

- 90% high watermark starts LRU eviction and targets the 80% low watermark.
- 95% hard watermark bypasses new cache writes and streams misses from the upstream registry until usage recovers.

## Cache consistency

- Every successful blob cache hit refreshes its access time.
- Shared blobs are removed only after the last repository reference is gone.
- Cache hits for the same digest stream concurrently under a shared read lock;
  cache writes and eviction take the exclusive side of that lock, so an
  in-flight response cannot be deleted underneath the reader.
- Scheduler checkpoints serialize a snapshot after releasing the request-path
  mutex, and shared-CAS digest lookups use an in-memory index instead of
  scanning the full scheduler state.
- Multiple upstream registries are selected from the incoming mirror Host.
  Their manifest/tag metadata is namespaced, while identical blob digests use
  one shared content-addressed payload and a repository cross-mount.
- A cross-upstream blob hit is served only after the selected upstream confirms
  that the digest belongs to the requested repository.

## Build the cache image

The [Dockerfile](../chart/images/registry-lru/Dockerfile) pins Distribution and its upstream fixes and defines the local patch order. Build from the repository root.

```sh
docker build -t registry-lru:local chart/images/registry-lru
```
