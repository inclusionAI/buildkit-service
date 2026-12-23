package main

import (
	"net/url"
	"testing"
)

func TestBatchFormatSelection(t *testing.T) {
	for _, tc := range []struct {
		site, query string
		oci, both   bool
	}{
		{"", "", true, false}, {"nydus", "", false, false}, {"nydus", "oci=true", true, false}, {"", "oci=false", false, false}, {"", "both-formats=true", false, true},
	} {
		t.Setenv("BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE", tc.site)
		q, _ := url.ParseQuery(tc.query)
		opts, err := buildOptionsFromQuery(q, "tcp://127.0.0.1:9094", "", "")
		if err != nil || opts.oci != tc.oci || opts.bothFormats != tc.both {
			t.Fatal(tc, err)
		}
		if _, err = resolveBuildModes(opts.oci, opts.bothFormats); err != nil {
			t.Fatal(err)
		}
		if tc.both {
			continue
		}
		out, err := exportOptionsFromQuery(q, "")
		if err != nil || out.oci != tc.oci {
			t.Fatal(tc, err)
		}
		q.Set("dragonfly-scheduler-addr", "localhost:8002")
		preheat, err := preheatOptionsFromQuery(q, "")
		if err != nil || preheat.oci != tc.oci {
			t.Fatal(tc, err)
		}
	}
	t.Setenv("BUILDCTL_BATCH_DEFAULT_IMAGE_TYPE", "bad")
	if _, err := queryOCI(url.Values{}, false); err == nil {
		t.Fatal("accepted invalid default")
	}
}
