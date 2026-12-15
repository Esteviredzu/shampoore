package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/version"
)

func versionString() string {
	if v := strings.TrimSpace(version.Full()); v != "" {
		return v
	}
	return "dev"
}

func cmdVersion() int {
	fmt.Printf("shampoore-client %s\n", versionString())
	if commit := strings.TrimSpace(version.Commit); commit != "" {
		fmt.Printf("commit: %s\n", commit)
	}
	if built := strings.TrimSpace(version.Built); built != "" {
		fmt.Printf("built:  %s\n", built)
	}
	dir, err := configDir()
	if err != nil {
		fmt.Printf("config: <unavailable: %v>\n", err)
		return 0
	}
	fmt.Printf("config: %s\n", dir)
	if path, err := storePath(); err == nil {
		fmt.Printf("store:  %s\n", path)
		if _, statErr := os.Stat(path); statErr != nil {
			fmt.Printf("status: no subscriptions saved yet\n")
		}
	}
	return 0
}
