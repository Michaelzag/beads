package eventprovenance

import (
	"strings"
	"testing"
)

const validMap = `{"version":1,"project_id":"6ae0edb5-e8a9-4232-9d88-7c36d12f556c","project_key":"project-key","database":"beads_project","repositories":[{"label":"repo:Alpha","repository_id":9007199254740993}]}`

func TestParseRepoMap(t *testing.T) {
	mapping, ok := parseRepoMap(validMap)
	if !ok || mapping.database != "beads_project" || mapping.projectID != "6ae0edb5-e8a9-4232-9d88-7c36d12f556c" || mapping.repositories["repo:Alpha"] != 9007199254740993 {
		t.Fatalf("valid map parsed incorrectly: %+v, %v", mapping, ok)
	}
	tests := []struct {
		name string
		raw  string
	}{
		{"missing", ""},
		{"malformed", validMap[:len(validMap)-1]},
		{"trailing", validMap + " {}"},
		{"unknown field", strings.Replace(validMap, `"version":1`, `"version":1,"extra":true`, 1)},
		{"duplicate key", strings.Replace(validMap, `"version":1`, `"version":1,"version":1`, 1)},
		{"wrong field case", strings.Replace(validMap, `"version"`, `"Version"`, 1)},
		{"wrong version", strings.Replace(validMap, `"version":1`, `"version":2`, 1)},
		{"missing version", strings.Replace(validMap, `"version":1,`, ``, 1)},
		{"invalid project UUID", strings.Replace(validMap, `6ae0edb5-e8a9-4232-9d88-7c36d12f556c`, `project-key`, 1)},
		{"noncanonical project UUID", strings.Replace(validMap, `6ae0edb5-e8a9-4232-9d88-7c36d12f556c`, `6AE0EDB5-E8A9-4232-9D88-7C36D12F556C`, 1)},
		{"nil project UUID", strings.Replace(validMap, `6ae0edb5-e8a9-4232-9d88-7c36d12f556c`, `00000000-0000-0000-0000-000000000000`, 1)},
		{"empty project key", strings.Replace(validMap, `"project-key"`, `""`, 1)},
		{"empty database", strings.Replace(validMap, `"beads_project"`, `""`, 1)},
		{"missing repository list", strings.Replace(validMap, `,"repositories":[{"label":"repo:Alpha","repository_id":9007199254740993}]`, ``, 1)},
		{"null repository list", strings.Replace(validMap, `[{"label":"repo:Alpha","repository_id":9007199254740993}]`, `null`, 1)},
		{"unknown repository field", strings.Replace(validMap, `"label":"repo:Alpha"`, `"label":"repo:Alpha","extra":true`, 1)},
		{"duplicate repository label field", strings.Replace(validMap, `"label":"repo:Alpha"`, `"label":"repo:Alpha","label":"repo:Alpha"`, 1)},
		{"invalid repository label", strings.Replace(validMap, `repo:Alpha`, `Repo:Alpha`, 1)},
		{"empty repository label", strings.Replace(validMap, `repo:Alpha`, `repo:`, 1)},
		{"zero repository ID", strings.Replace(validMap, `9007199254740993`, `0`, 1)},
		{"negative repository ID", strings.Replace(validMap, `9007199254740993`, `-1`, 1)},
		{"fractional repository ID", strings.Replace(validMap, `9007199254740993`, `1.5`, 1)},
		{"overflow repository ID", strings.Replace(validMap, `9007199254740993`, `9223372036854775808`, 1)},
		{"quoted repository ID", strings.Replace(validMap, `9007199254740993`, `"123"`, 1)},
		{"duplicate label same ID", strings.Replace(validMap, `}]`, `},{"label":"repo:Alpha","repository_id":9007199254740993}]`, 1)},
		{"duplicate label different ID", strings.Replace(validMap, `}]`, `},{"label":"repo:Alpha","repository_id":123}]`, 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, ok := parseRepoMap(tt.raw); ok {
				t.Fatal("invalid map accepted")
			}
		})
	}
}

func TestRepositoryID(t *testing.T) {
	mapping, ok := parseRepoMap(validMap)
	if !ok {
		t.Fatal("valid map rejected")
	}
	tests := []struct {
		name   string
		labels []string
		want   int64
	}{
		{"exact", []string{"repo:Alpha"}, 9007199254740993},
		{"nonprimary ignored", []string{"project:key", "Repo:Beta", "repo:Alpha"}, 9007199254740993},
		{"no primary", []string{"project:key"}, 0},
		{"wrong case", []string{"repo:alpha"}, 0},
		{"no normalization", []string{"repo:Alpha "}, 0},
		{"unknown repository", []string{"repo:Beta"}, 0},
		{"ambiguous primary", []string{"repo:Alpha", "repo:Beta"}, 0},
		{"duplicate primary", []string{"repo:Alpha", "repo:Alpha"}, 0},
		{"bare primary also ambiguous", []string{"repo:Alpha", "repo:"}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := mapping.repositoryID(tt.labels); got != tt.want {
				t.Fatalf("repository ID = %d, want %d", got, tt.want)
			}
		})
	}
}
