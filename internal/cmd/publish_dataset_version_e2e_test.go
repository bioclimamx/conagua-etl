package cmd_test

// The --dataset-version flag on the real binary: a missing or malformed
// value is refused, in full and partial runs alike, before the database
// is opened or --out exists; and a value given on the command line is
// read back from every artifact that states the dataset's version. The
// round trip runs under two versions, neither the one the other specs
// publish as, so a value fixed anywhere in the program cannot pass, and
// each deposit is scanned whole for a version statement other than its
// own.

import (
	"encoding/json"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"github.com/parquet-go/parquet-go"
)

// datasetVersionStatementRE matches a dotted version stated as one, in
// prose ("Version 1.2"), YAML (version: "1.2"), JSON ("version": "1.2"),
// or a Parquet created_by ("version 1.2(build"). The leading class keeps
// out keys that merely end in "version", such as the citation format's
// own cff-version.
var datasetVersionStatementRE = regexp.MustCompile(`(?i)(?:^|[^-_a-z])version"?:?\s+"?v?(\d+(?:\.\d+)+)`)

// otherVersions returns every version text states that is not version.
func otherVersions(text, version string) []string {
	var out []string
	for _, m := range datasetVersionStatementRE.FindAllStringSubmatch(text, -1) {
		if m[1] != version {
			out = append(out, m[1])
		}
	}
	return out
}

// parquetCreatedBy reads the writer string from a Parquet file's footer.
func parquetCreatedBy(name, data string) string {
	f, err := parquet.OpenFile(strings.NewReader(data), int64(len(data)))
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), name)
	return f.Metadata().CreatedBy
}

var _ = Describe("conagua-etl publish --dataset-version", func() {
	// The database path does not exist: a run that got as far as opening
	// it would fail naming the open instead of the flag. The binary is
	// launched directly because the shared helper supplies the flag.
	DescribeTable("refuses a missing or malformed value before the database is opened, writing nothing",
		func(want string, extra ...string) {
			dir := GinkgoT().TempDir()
			args := append([]string{"publish", "--db", filepath.Join(dir, "absent.db"),
				"--out", filepath.Join(dir, "deposit")}, extra...)
			session, err := gexec.Start(exec.Command(binPath, args...), GinkgoWriter, GinkgoWriter)
			Expect(err).NotTo(HaveOccurred())
			Eventually(session, 30*time.Second).Should(gexec.Exit(1))
			Expect(string(session.Err.Contents())).To(Equal(wantNoVCSWarning +
				"error: --dataset-version: " + want + " (expected two or three dot-separated numbers, such as 0.1.1)\n"))
			Expect(session.Out.Contents()).To(BeEmpty())
			Expect(listDir(dir)).To(BeEmpty())
		},
		Entry("no flag, full run", "the dataset version is required"),
		Entry("no flag, --only docs", "the dataset version is required", "--only", "docs"),
		Entry("no flag, --only raw", "the dataset version is required", "--only", "raw"),
		Entry("no flag, --only national-sqlite", "the dataset version is required", "--only", "national-sqlite"),
		Entry("no flag, --state", "the dataset version is required", "--state", "yuc"),
		Entry("no flag, --state and --only", "the dataset version is required", "--state", "yuc", "--only", "tabular"),
		Entry("no flag, a valid --doi", "the dataset version is required", "--doi", "10.5281/zenodo.1234567"),
		Entry("an explicit empty value", "the dataset version is required", "--dataset-version", ""),
		Entry("a leading v, full run", `"v0.1.1" is not a dataset version`, "--dataset-version", "v0.1.1"),
		Entry("a leading v, partial run", `"v0.1.1" is not a dataset version`,
			"--dataset-version", "v0.1.1", "--state", "yuc", "--only", "docs"),
		Entry("one number", `"1" is not a dataset version`, "--dataset-version", "1"),
		Entry("a trailing space", `"0.1.1 " is not a dataset version`, "--dataset-version", "0.1.1 "),
	)

	It("documents the flag as required, and its refusal under exit 1, in --help", func() {
		session, err := gexec.Start(exec.Command(binPath, "publish", "--help"), GinkgoWriter, GinkgoWriter)
		Expect(err).NotTo(HaveOccurred())
		Eventually(session, 30*time.Second).Should(gexec.Exit(0))
		help := string(session.Out.Contents())
		Expect(help).To(ContainSubstring("--dataset-version is required in every run, partial ones included"))
		Expect(help).To(ContainSubstring("a missing or malformed --dataset-version"))
		Expect(help).To(MatchRegexp(`--dataset-version string\s+Required\.`))
	})

	DescribeTable("writes the given version into every artifact that states one, and no other version into any",
		func(version string) {
			dbPath := seedPublishDB()
			root := filepath.Join(GinkgoT().TempDir(), "snapshots")
			seedPublishSnapshot(root)
			out := filepath.Join(GinkgoT().TempDir(), "deposit")
			session := runPublishToExit(dbPath, out, "--root", root, "--dataset-version", version)
			Expect(session.ExitCode()).To(Equal(0))
			Expect(string(session.Err.Contents())).To(ContainSubstring("  dataset-version=" + version + "  doi=none\n"))

			citation := "Pablo Trinidad (2026). BioclimaMX Stations: Mexican Climate Station Records (CONAGUA), " +
				"Augmented with NASA POWER. Version " + version + ". Zenodo."
			read := func(name string) string { return string(readBytes(filepath.Join(out, name))) }

			m, _ := readManifest(out)
			Expect(m.Dataset.Version).To(Equal(version))
			Expect(m.Dataset.SuggestedCitation).To(Equal(citation))

			scalars, _, _ := cffDocument(read("CITATION.cff"))
			Expect(scalars["version"]).To(Equal(`"` + version + `"`))

			var stub struct {
				Metadata struct {
					Version string `json:"version"`
				} `json:"metadata"`
			}
			Expect(json.Unmarshal([]byte(read("zenodo-metadata.json")), &stub)).To(Succeed())
			Expect(stub.Metadata.Version).To(Equal(version))

			var dict struct {
				Dataset struct {
					Version           string `json:"version"`
					SuggestedCitation string `json:"suggested_citation"`
				} `json:"dataset"`
			}
			Expect(json.Unmarshal([]byte(read("DATA-DICTIONARY.json")), &dict)).To(Succeed())
			Expect(dict.Dataset.Version).To(Equal(version))
			Expect(dict.Dataset.SuggestedCitation).To(Equal(citation))

			for _, name := range []string{"README.md", "NOTICE", "QA-REPORT.md", "DATA-DICTIONARY.md"} {
				Expect(read(name)).To(ContainSubstring("\nVersion "+version+". Snapshot "), name)
			}
			Expect(read("README.md")).To(ContainSubstring("\n> " + citation + "\n"))

			// Every top-level text file, then every member of every archive
			// but the source files republished verbatim.
			profiles, parquets := map[string]int{}, map[string]int{}
			for _, name := range listDir(out) {
				if !strings.HasSuffix(name, ".zip") {
					Expect(otherVersions(read(name), version)).To(BeEmpty(), name)
					continue
				}
				if strings.HasPrefix(name, "conagua-raw-") {
					continue
				}
				for _, e := range readZipEntries(filepath.Join(out, name)) {
					where := name + ":" + e.Name
					Expect(otherVersions(e.Content, version)).To(BeEmpty(), where)
					switch {
					case strings.HasSuffix(e.Name, "/profile.json"):
						profiles[name]++
						var p struct {
							Meta struct {
								SuggestedCitation string `json:"suggested_citation"`
							} `json:"meta"`
						}
						Expect(json.Unmarshal([]byte(e.Content), &p)).To(Succeed(), where)
						Expect(p.Meta.SuggestedCitation).To(Equal(citation), where)
					case strings.HasSuffix(e.Name, ".parquet"):
						parquets[name]++
						Expect(parquetCreatedBy(where, e.Content)).To(
							Equal("conagua-etl version "+version+"(build parquet-go-v0.32.0)"), where)
					}
				}
			}
			// The loop above proves nothing about an archive it found no
			// file in, so the archives that hold each kind are pinned.
			Expect(profiles).To(And(HaveLen(3), HaveKey("ags-json.zip"), HaveKey("yuc-json.zip"), HaveKey("national-json.zip")))
			Expect(parquets).To(Equal(map[string]int{
				"ags-tabular.zip": len(wantParquetTables), "yuc-tabular.zip": len(wantParquetTables),
				"national-parquet.zip": len(wantParquetTables),
			}))
		},
		Entry("three numbers", "5.6.7"),
		Entry("two numbers", "12.34"),
	)
})
