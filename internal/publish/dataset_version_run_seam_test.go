package publish_test

// Options.DatasetVersion at the Run seam: Run itself refuses a missing
// or malformed version, whatever the groups, before writing; and two full
// deposits of one database on one clock, built under two versions of
// equal length, differ in nothing but the version: substituting one for
// the other in every file and every archive member turns the first
// deposit into the second. A version fixed in the program would survive
// that substitution unnoticed, so the files that state the version are
// pinned too. Equal length keeps line wrapping and binary offsets in step.

import (
	"context"
	"path/filepath"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/bioclimamx/conagua-etl/internal/publish"
)

var _ = Describe("Run's dataset version", func() {
	DescribeTable("is refused when missing or malformed, before anything is written",
		func(opts publish.Options, want string) {
			db := openTempDB()
			seedTwoStates(db)
			seedRuns(db)
			opts.OutDir = filepath.Join(GinkgoT().TempDir(), "deposit")
			opts.Now = fixedClock
			rec := &recorder{}
			report, err := publish.Run(context.Background(), db, opts, rec.record)
			Expect(err).To(MatchError("publish: " + want + " (expected two or three dot-separated numbers, such as 0.1.1)"))
			Expect(report).To(BeNil())
			Expect(rec.events).To(BeEmpty())
			Expect(opts.OutDir).NotTo(BeAnExistingFile())
		},
		Entry("missing, full run", publish.Options{}, "the dataset version is required"),
		Entry("missing, one group", publish.Options{Only: []string{"national-sqlite"}}, "the dataset version is required"),
		Entry("missing, one state", publish.Options{States: []string{"yuc"}}, "the dataset version is required"),
		Entry("malformed", publish.Options{DatasetVersion: "v0.1"}, `"v0.1" is not a dataset version`),
	)

	It("is the only thing two deposits built under two versions differ in", func() {
		const versionA, versionB = "5.6.7", "12.34"
		db := openTempDB()
		ids := seedTwoStates(db)
		seedPower(db, ids)
		seedRuns(db)
		seedNational(db, ids)
		root := GinkgoT().TempDir()
		seedRawSnapshot(root)

		build := func(version string) string {
			GinkgoHelper()
			out := filepath.Join(GinkgoT().TempDir(), "deposit")
			report, err := publish.Run(context.Background(), db, publish.Options{
				OutDir: out, SnapshotRoot: root, ETLGitSHA: "abc123", Now: fixedClock, DatasetVersion: version,
			}, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(report.Failed).To(BeZero())
			return out
		}
		outA, outB := build(versionA), build(versionB)
		// states reports whether a file or archive member names the version:
		// every profile through its citation, every Parquet file through its
		// created_by, and every docs file but the license text.
		states := func(name string) bool {
			return strings.HasSuffix(name, "/profile.json") || strings.HasSuffix(name, ".parquet") ||
				(slices.Contains(docsNames, name) && name != "LICENSE")
		}
		relabelled := func(data []byte) string { return strings.ReplaceAll(string(data), versionA, versionB) }

		Expect(dirNames(outB)).To(Equal(dirNames(outA)))
		for _, name := range dirNames(outA) {
			pathA, pathB := filepath.Join(outA, name), filepath.Join(outB, name)
			switch {
			case name == "CHECKSUMS":
				// Digests of the files compared here.
			case name == "manifest.json":
				// The files list holds digests and sizes; the rest is held whole.
				a, b := readManifest(outA), readManifest(outB)
				Expect(a.Dataset).To(Equal(publish.DatasetMetadata(seededSnapshot, versionA, "")))
				Expect(b.Dataset).To(Equal(publish.DatasetMetadata(seededSnapshot, versionB, "")))
				a.Dataset, b.Dataset = publish.Dataset{}, publish.Dataset{}
				a.Files, b.Files = nil, nil
				Expect(b).To(Equal(a))
			case strings.HasSuffix(name, ".zip"):
				namesA, a := zipContents(pathA)
				namesB, b := zipContents(pathB)
				Expect(namesB).To(Equal(namesA), name)
				for _, member := range namesA {
					Expect(strings.Contains(string(a[member]), versionA)).To(Equal(states(member)), name+":"+member)
					// A plain bool: a mismatch must not dump a binary member.
					Expect(string(b[member]) == relabelled(a[member])).To(BeTrue(), name+":"+member)
				}
			default:
				Expect(strings.Contains(string(readFile(pathA)), versionA)).To(Equal(states(name)), name)
				Expect(string(readFile(pathB))).To(Equal(relabelled(readFile(pathA))), name)
			}
		}
	})
})
