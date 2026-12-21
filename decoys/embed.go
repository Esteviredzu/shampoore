package decoys

import (
	"embed"
	"io/fs"
)

//go:embed all:livekit all:sws
var embedded embed.FS

func Site(name string) fs.FS {
	if name == "" {
		return nil
	}
	site, err := fs.Sub(embedded, name)
	if err != nil {
		return nil
	}
	if _, err := fs.Stat(site, "."); err != nil {
		return nil
	}
	return site
}
