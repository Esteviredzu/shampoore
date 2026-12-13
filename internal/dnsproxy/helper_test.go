package dnsproxy

import (
	"os"
	"path/filepath"
)

func writeRuleFile(dir, rules string) error {
	if err := os.WriteFile(filepath.Join(dir, "p.rules"), []byte(rules+"\n"), 0o600); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"p": true}`), 0o600)
}
