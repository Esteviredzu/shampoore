package version

import "strings"

var Version = "v2.0.0"

var (
	Commit = ""
	Built  = ""
)

func Current() string {
	trimmed := strings.TrimSpace(Version)
	if trimmed == "" {
		return "dev"
	}
	return trimmed
}

func Full() string {
	out := Current()
	if commit := strings.TrimSpace(Commit); commit != "" {
		out += "+" + commit
	}
	return out
}
