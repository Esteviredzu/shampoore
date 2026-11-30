package silo

import "testing"

func TestConfigRejectsOversizedFileBounds(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AccessKey = "key"
	cfg.SecretKey = "secret"
	cfg.MaxFileSizeKB = maxAllowedFileSizeKB + 1
	if err := cfg.Validate(); err == nil {
		t.Fatal("oversized max_file_size_kb was accepted")
	}

	cfg = DefaultConfig()
	cfg.AccessKey = "key"
	cfg.SecretKey = "secret"
	cfg.MaxFileSizeKB = maxAllowedFileSizeKB
	if err := cfg.Validate(); err != nil {
		t.Fatalf("limit value rejected: %v", err)
	}
}
