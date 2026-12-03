package issueops

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"
)

func TestOrdinaryCloseSnapshotDigestDerivation(t *testing.T) {
	const acceptance = "  café\r\n\t"
	labels := []string{"repo:z", "Repo:ignored", "repo:Alpha", "repo:z", "other"}
	repos, view := closeSnapshotDigests(acceptance, labels)
	if want := []string{"repo:z", "repo:Alpha", "repo:z"}; !slices.Equal(repos, want) {
		t.Fatalf("literal repo labels = %q, want %q", repos, want)
	}
	digest := func(s string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(s))) }
	if view.ExpectedAcceptanceDigest != digest(acceptance) || view.ExpectedRepoLabelsDigest != digest("repo:Alpha\nrepo:z\nrepo:z") {
		t.Fatalf("unexpected digests: %+v", view)
	}
	repos, view = closeSnapshotDigests("", []string{"Repo:ignored"})
	if repos == nil || len(repos) != 0 || view.ExpectedRepoLabelsDigest != digest("") {
		t.Fatalf("no literal repo labels = %v, %+v; want an empty JSON array and digest of empty text", repos, view)
	}
}
