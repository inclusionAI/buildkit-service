package builddaemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/core/remotes"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/distribution/reference"
	digest "github.com/opencontainers/go-digest"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"io"
	"net/http"
	"net/url"
)

// The existing runner exports one platform per Solve. Check its small manifest
// in full and confirm each dependency at the registry without transferring layers.
func verifyStageManifest(ctx context.Context, r remotes.Resolver, ref string, top v1.Descriptor, format string, c *http.Client, auth docker.Authorizer) error {
	if !images.IsManifestType(top.MediaType) || top.Size <= 0 || top.Size > 4<<20 {
		return errors.New("unsupported single-platform attempt manifest")
	}
	fetch, err := r.Fetcher(ctx, ref)
	if err != nil {
		return err
	}
	body, err := fetch.Fetch(ctx, top)
	if err != nil {
		return err
	}
	defer body.Close()
	raw, err := io.ReadAll(io.LimitReader(body, top.Size+1))
	if err != nil {
		return err
	}
	if int64(len(raw)) != top.Size || digest.FromBytes(raw) != top.Digest {
		return errors.New("attempt manifest digest mismatch")
	}
	var m v1.Manifest
	if err = json.Unmarshal(raw, &m); err != nil {
		return err
	}
	bootstrap := false
	for _, layer := range m.Layers {
		if layer.Annotations["containerd.io/snapshot/nydus-bootstrap"] == "true" {
			bootstrap = true
		}
	}
	if m.SchemaVersion != 2 || bootstrap != (format == imageTypeNydus) {
		return errors.New("attempt manifest format or Nydus bootstrap mismatch")
	}
	n, err := reference.ParseNormalizedNamed(ref)
	if err != nil {
		return err
	}
	host := reference.Domain(n)
	scheme := "https"
	if registryUsesPlainHTTP(host) {
		scheme = "http"
	}
	for _, blob := range append(m.Layers, m.Config) {
		if blob.Digest.Validate() != nil || blob.Size < 0 {
			return errors.New("invalid attempt dependency descriptor")
		}
		u := url.URL{Scheme: scheme, Host: host, Path: "/v2/" + reference.Path(n) + "/blobs/" + blob.Digest.String()}
		if err = checkRegistryBlob(ctx, c, auth, u.String(), blob); err != nil {
			return err
		}
	}
	return nil
}
func checkRegistryBlob(ctx context.Context, c *http.Client, auth docker.Authorizer, target string, d v1.Descriptor) error {
	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, target, nil)
		if err != nil {
			return err
		}
		if err = auth.Authorize(ctx, req); err != nil {
			return err
		}
		resp, err := c.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			if err = auth.AddResponses(ctx, []*http.Response{resp}); err != nil {
				return err
			}
			continue
		}
		if resp.StatusCode != http.StatusOK || resp.ContentLength != d.Size || resp.Header.Get("Docker-Content-Digest") != d.Digest.String() {
			return fmt.Errorf("registry dependency %s: HEAD status %d or descriptor mismatch", d.Digest, resp.StatusCode)
		}
		return nil
	}
	return errors.New("could not authenticate registry dependency check")
}
