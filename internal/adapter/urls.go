package adapter

import (
	"regexp"
	"strings"
)

var urlRE = regexp.MustCompile(`https://[^\s<>"']+`)
var patterns = []struct {
	kind string
	re   *regexp.Regexp
}{
	{"pr_url", regexp.MustCompile(`^https://github\.com/[^/]+/[^/]+/pull/[0-9]+$`)},
	{"pr_url", regexp.MustCompile(`^https://gitlab\.com/.+/-/merge_requests/[0-9]+$`)},
	{"ci_url", regexp.MustCompile(`^https://github\.com/[^/]+/[^/]+/actions/runs/[0-9]+$`)},
	{"ci_url", regexp.MustCompile(`^https://gitlab\.com/.+/-/pipelines/[0-9]+$`)},
	{"ci_url", regexp.MustCompile(`^https://buildkite\.com/.+/builds/[0-9]+$`)},
}

func ExtractURLs(text string) []ExtractedURL {
	seen := map[string]bool{}
	var out []ExtractedURL
	for _, raw := range urlRE.FindAllString(text, -1) {
		u := strings.TrimRight(raw, ".,);]>\"'")
		kind := ""
		for _, p := range patterns {
			if p.re.MatchString(u) {
				kind = p.kind
				break
			}
		}
		if strings.HasPrefix(u, "https://app.circleci.com/pipelines/") {
			kind = "ci_url"
		}
		if kind != "" && !seen[u] {
			seen[u] = true
			out = append(out, ExtractedURL{Kind: kind, URI: u})
		}
	}
	return out
}
