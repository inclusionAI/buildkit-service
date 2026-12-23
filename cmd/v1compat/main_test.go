package main

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"buildctl-batch/compat"
)

func TestFailedCasesExitNonzero(t *testing.T) {
	if os.Getenv("V1COMPAT_TEST_CHILD") == "1" {
		args := flag.Args()
		flag.CommandLine = flag.NewFlagSet("v1compat", flag.ExitOnError)
		os.Args = append([]string{"v1compat"}, args...)
		main()
		return
	}
	report := filepath.Join(t.TempDir(), "report.json")
	for _, out := range []string{"", report} {
		// An invalid URL fails before any network connection.
		cmd := exec.Command(os.Args[0], "-test.run=^TestFailedCasesExitNonzero$", "--", "-base", "://invalid", "-classes", "registry", "-registry-existing", "test.example/a:yes", "-registry-missing", "test.example/a:no", "-out", out)
		cmd.Env = append(os.Environ(), "V1COMPAT_TEST_CHILD=1")
		output, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 {
			t.Fatalf("out=%q: %v %s", out, err, output)
		}
	}
	data, err := os.ReadFile(report)
	if err != nil {
		t.Fatal(err)
	}
	var results []compat.Result
	if err = json.Unmarshal(data, &results); err != nil {
		t.Fatal(err)
	}
	if pass, failures := compat.Failures(results); pass || len(failures) != 2 {
		t.Fatalf("unexpected report: %s", data)
	}
}
