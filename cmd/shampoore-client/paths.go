package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	configDirEnv = "SHAMPOORE_CONFIG_DIR"

	storeFileName = "subscriptions.json"

	rulesDirName    = "rules"
	catalogsDirName = "catalogs"
)

func executableDir() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locate executable: %w", err)
	}
	if resolved, resolveErr := filepath.EvalSymlinks(exe); resolveErr == nil && resolved != "" {
		exe = resolved
	}
	return filepath.Dir(exe), nil
}

func configDir() (string, error) {
	if env := strings.TrimSpace(os.Getenv(configDirEnv)); env != "" {
		return env, nil
	}
	if xdg := strings.TrimSpace(os.Getenv("XDG_CONFIG_HOME")); xdg != "" {
		dir := filepath.Join(xdg, "shampoore")
		if err := os.MkdirAll(dir, storeDirMode); err == nil {
			return dir, nil
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dir := filepath.Join(home, ".config", "shampoore")
		if err := os.MkdirAll(dir, storeDirMode); err == nil {
			return dir, nil
		}
	}
	return executableDir()
}

func storePath() (string, error) {
	if env := strings.TrimSpace(os.Getenv("SHAMPOORE_SUBSCRIPTIONS")); env != "" {
		return env, nil
	}
	dir, err := configDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, storeFileName), nil
}

func ensureDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("empty directory")
	}
	if err := os.MkdirAll(dir, storeDirMode); err != nil {
		return "", fmt.Errorf("create %s: %w", dir, err)
	}
	return dir, nil
}

func bytesReader(data []byte) *bytes.Reader { return bytes.NewReader(data) }
