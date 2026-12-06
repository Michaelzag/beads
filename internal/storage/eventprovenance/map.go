package eventprovenance

import (
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	mapEnv     = "ATLAS_BD_EVENT_REPO_MAP"
	version    = 1
	seedPath   = "/run/atlas/repo-provenance/signing.seed"
	repoPrefix = "repo:"
)

type repoMap struct {
	database     string
	projectID    string
	repositories map[string]int64
}

// decodeObject accepts only the exact expected fields, once each. The standard
// struct decoder alone accepts duplicate keys and case-insensitive field names.
func decodeObject(raw string, fields map[string]any) bool {
	decoder := json.NewDecoder(strings.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	seen := make(map[string]bool, len(fields))
	for decoder.More() {
		token, err := decoder.Token()
		key, ok := token.(string)
		if err != nil || !ok || seen[key] {
			return false
		}
		dest, ok := fields[key]
		if !ok || decoder.Decode(dest) != nil {
			return false
		}
		seen[key] = true
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return false
	}
	_, err := decoder.Token()
	return err == io.EOF && len(seen) == len(fields)
}

func parseRepoMap(raw string) (repoMap, bool) {
	var mapVersion int
	var projectID, projectKey, database string
	var entries []json.RawMessage
	if !utf8.ValidString(raw) || !decodeObject(raw, map[string]any{
		"version":      &mapVersion,
		"project_id":   &projectID,
		"project_key":  &projectKey,
		"database":     &database,
		"repositories": &entries,
	}) {
		return repoMap{}, false
	}
	id, err := uuid.Parse(projectID)
	if err != nil || id == uuid.Nil || id.String() != projectID || mapVersion != version || projectKey == "" || database == "" || entries == nil {
		return repoMap{}, false
	}
	repositories := make(map[string]int64, len(entries))
	for _, entry := range entries {
		var label string
		var repositoryID int64
		if !decodeObject(string(entry), map[string]any{
			"label":         &label,
			"repository_id": &repositoryID,
		}) || !strings.HasPrefix(label, repoPrefix) || label == repoPrefix || repositoryID <= 0 {
			return repoMap{}, false
		}
		if _, duplicate := repositories[label]; duplicate {
			return repoMap{}, false
		}
		repositories[label] = repositoryID
	}
	return repoMap{database: database, projectID: projectID, repositories: repositories}, true
}

// repositoryID requires exactly one primary label, even if only one of several
// labels appears in the trusted map. Neither spelling nor case is normalized.
func (m repoMap) repositoryID(labels []string) int64 {
	var primary string
	for _, label := range labels {
		if strings.HasPrefix(label, repoPrefix) {
			if primary != "" {
				return 0
			}
			primary = label
		}
	}
	return m.repositories[primary]
}
