package durable

import "testing"

func TestHTTPConfiguredSyncCount(t *testing.T) {
	for _, tc := range []struct {
		setting string
		want    int
	}{
		{"", 0}, {"   ", 0}, {"*", 1}, {"node_a, node_b", 1}, {`"2_nodes", node_b`, 1},
		{"ANY 2 (a,b,c)", 2}, {" first 3 (a,b,c) ", 3}, {"2(a,b,c)", 2},
		{"ANY 1 (a,b)", 1},
	} {
		if got := configuredSyncCount(tc.setting); got != tc.want {
			t.Errorf("%q requires %d acknowledgements, want %d", tc.setting, got, tc.want)
		}
	}
}
