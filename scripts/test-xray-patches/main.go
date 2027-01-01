// Run the reviewed tests in the locally replaced Xray module.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/cedar2025/xboard-node/scripts/internal/sources"
)

const xray = "github.com/xtls/xray-core/"

// Keep the required package/name pairs independent of test discovery. A
// removed or renamed test must not silently disappear during an upgrade.
var required = map[string][]string{
	xray + "app/dispatcher": {
		"TestLoopbackAccessAndOwnership",
		"TestLoopbackInterruptAndRecheck",
		"TestLoopbackTimeoutAndEndpoint",
	},
	xray + "app/log": {
		"TestNodeLogNativeHandler",
		"TestNodeLogPartialConstruction",
	},
	xray + "app/proxyman/inbound":   {"TestNodeLogWorker"},
	xray + "common/errors":          {"TestNodeLogAdmission"},
	xray + "common/log":             {"TestNodeLogDelivery"},
	xray + "proxy/shadowsocks_2022": {"TestManagedUDPSessionLifetime"},
	xray + "proxy/vless/multiplex": {
		"TestManagedParkedExpiration",
		"TestManagedResponseOwnership",
		"TestRetainedPacketRetryCountsOneSubmission",
		"TestSessionCloseXUDPWithTimeoutWrapperReader",
	},
	xray + "transport/internet": {
		"TestClosedDialerFeaturesDoNotBorrowCurrentInstance",
		"TestNodeScopedResolver",
	},
	xray + "transport/internet/raw": {"TestNodeLogListener"},
}

func main() {
	tags := flag.String("tags", "", "same build tags as the node")
	flag.Parse()
	if err := run(*tags); err != nil {
		fmt.Fprintln(os.Stderr, "Xray patch tests:", err)
		os.Exit(1)
	}
}

// Compare the reviewed list against the test declarations added by the
// pinned patch. Only the Go test events below can prove they actually ran.
func selectors(patch string, suite map[string][]string) ([]string, []string, error) {
	decl := regexp.MustCompile(`^\+func (Test[A-Z0-9_]\w*)\(`)
	added := make(map[string]bool)
	var file string
	for line := range strings.SplitSeq(patch, "\n") {
		if name, ok := strings.CutPrefix(line, "+++ b/"); ok {
			file = name
		}
		if strings.HasSuffix(file, "_test.go") {
			if m := decl.FindStringSubmatch(line); m != nil {
				added[xray+path.Dir(file)+" "+m[1]] = true
			}
		}
	}

	packages := slices.Sorted(maps.Keys(suite))
	var names []string
	for _, pkg := range packages {
		for _, name := range suite[pkg] {
			key := pkg + " " + name
			if !added[key] {
				return nil, nil, fmt.Errorf("duplicate or missing from Xray patch: %s", key)
			}
			delete(added, key)
			names = append(names, regexp.QuoteMeta(name))
		}
	}
	if len(added) != 0 {
		return nil, nil, fmt.Errorf("unlisted Xray patch tests: %s", strings.Join(slices.Sorted(maps.Keys(added)), ", "))
	}
	if len(names) == 0 {
		return nil, nil, errors.New("empty test list")
	}
	return packages, names, nil
}

func run(tags string) error {
	patch, err := os.ReadFile(filepath.Join("patches", sources.Xray.Patch))
	if err != nil {
		return err
	}
	packages, names, err := selectors(string(patch), required)
	if err != nil {
		return err
	}
	args := []string{"test", "-mod=readonly", "-tags", tags, "-race", "-count=1", "-json", "-run", "^(" + strings.Join(names, "|") + ")$"}
	cmd := exec.Command("go", append(args, packages...)...)
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	// A successful go test can mean "no tests to run". Conversely, a
	// complete event stream cannot override a nonzero command exit.
	if err := errors.Join(err, verify(bytes.NewReader(data), os.Stdout, required)); err != nil {
		return err
	}
	fmt.Printf("Xray patch tests: %d top-level tests passed in %d packages\n", len(names), len(packages))
	return nil
}

// Require one run followed by one pass for each top-level test, plus a pass
// for each package. Subtests may vary in number but must not skip or fail.
func verify(input io.Reader, log io.Writer, suite map[string][]string) error {
	pending := make(map[string]string) // next expected action per package/test
	for pkg, names := range suite {
		pending[pkg] = "pass" // Packages have no run event.
		for _, name := range names {
			pending[pkg+" "+name] = "run"
		}
	}
	dec := json.NewDecoder(input)
	var issues []error
	for {
		var e struct{ Action, Package, Test, Output string }
		if err := dec.Decode(&e); err == io.EOF {
			break
		} else if err != nil {
			return fmt.Errorf("decode go test events: %w", err)
		}
		if e.Output != "" {
			fmt.Fprint(log, e.Output)
		}
		key := e.Package
		if e.Test != "" {
			key += " " + e.Test
		}
		switch e.Action {
		case "skip", "fail", "build-fail":
			issues = append(issues, fmt.Errorf("%s: %s", key, e.Action))
		case "run", "pass":
			if strings.Contains(e.Test, "/") {
				continue
			}
			if pending[key] != e.Action {
				issues = append(issues, fmt.Errorf("unexpected %s: %s", e.Action, key))
			} else if e.Action == "run" {
				pending[key] = "pass"
			} else {
				delete(pending, key)
			}
		}
	}
	if len(pending) > 0 {
		issues = append(issues, fmt.Errorf("missing test results: %s", strings.Join(slices.Sorted(maps.Keys(pending)), ", ")))
	}
	return errors.Join(issues...)
}
