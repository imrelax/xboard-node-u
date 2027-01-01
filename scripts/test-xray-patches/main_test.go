package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cedar2025/xboard-node/scripts/internal/sources"
)

func TestRequiredMatchesXrayPatch(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "patches", sources.Xray.Patch))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := selectors(string(data), required); err != nil {
		t.Fatal(err)
	}
}

func TestSelectors(t *testing.T) {
	const patch = "+++ b/app/log/example_test.go\n+func TestAdded(t *testing.T) {}\n"
	for _, tc := range []struct {
		name, patch string
		list        []string
		want        string
	}{
		{"unlisted", patch, nil, "unlisted Xray patch tests: " + xray + "app/log TestAdded"},
		{"renamed", patch, []string{"TestOld"}, "missing from Xray patch: " + xray + "app/log TestOld"},
		{"duplicate", patch, []string{"TestAdded", "TestAdded"}, "duplicate"},
		{"empty", "", nil, "empty test list"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := selectors(tc.patch, map[string][]string{xray + "app/log": tc.list})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}

func TestVerify(t *testing.T) {
	suite := map[string][]string{"one": {"TestA"}, "two": {"TestB"}}
	event := func(pkg, test, action string) string {
		return fmt.Sprintf("{\"Package\":%q,\"Test\":%q,\"Action\":%q}\n", pkg, test, action)
	}
	runA := event("one", "TestA", "run")
	passA := event("one", "TestA", "pass")
	doneA := event("one", "", "pass")
	runB := event("two", "TestB", "run")
	passB := event("two", "TestB", "pass")
	doneB := event("two", "", "pass")
	all := runA + runB + passB + doneB + passA + doneA
	for _, tc := range []struct {
		name, stream, want string
	}{
		{"interleaved", all, ""},
		{"empty", "", "missing test results"},
		{"no matches", doneA + doneB, "one TestA"},
		{"partial", runA + passA + doneA + doneB, "two TestB"},
		{"wrong package", event("two", "TestA", "run") + all, "unexpected run: two TestA"},
		{"not run", passA + doneA + runB + passB + doneB, "unexpected pass: one TestA"},
		{"duplicate", all + passB, "unexpected pass: two TestB"},
		{"skip", runA + event("one", "TestA", "skip") + doneA, "one TestA: skip"},
		{"skip subtest", event("one", "TestA/child", "skip") + all, "one TestA/child: skip"},
		{"failure", runA + event("one", "TestA", "fail"), "one TestA: fail"},
		{"package not finished", strings.TrimSuffix(all, doneA), "missing test results: one"},
		{"truncated", all + "{", "decode go test events"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log strings.Builder
			err := verify(strings.NewReader(`{"Action":"output","Output":"diagnostic\n"}`+tc.stream), &log, suite)
			if log.String() != "diagnostic\n" {
				t.Fatal("lost Go test output")
			}
			if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}
