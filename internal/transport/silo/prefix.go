package silo

import (
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

func sanitizeUserID(userID string) (string, error) {
	return s3.SanitizeUserID(userID)
}

func namespaceRoot(tunnelID string) string {
	return s3.NamespaceRoot(tunnelID)
}

func UserPrefix(tunnelID, userID string) string {
	return s3.UserPrefix(tunnelID, userID)
}

func buildPrefixes(cfg *Config, role string) (writePrefix, readPrefix string) {
	return s3.BuildPrefixes(cfg.TunnelID, cfg.UserID, role)
}

func C2SPrefix(tunnelID, userID string) string {
	write, _ := s3.BuildPrefixes(tunnelID, userID, "client")
	return write
}

func ParseUserFromKey(key string) (string, bool) {
	return s3.ParseUserFromKey(key)
}
