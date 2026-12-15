package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Esteviredzu/shampoore/internal/app"
)

type transportsRow struct {
	Kind        string   `json:"kind"`
	DisplayName string   `json:"display_name"`
	Engine      string   `json:"engine,omitempty"`
	EngineName  string   `json:"engine_display_name,omitempty"`
	DomainField string   `json:"domain_field,omitempty"`
	Scheme      string   `json:"default_scheme,omitempty"`
	Fields      []string `json:"fields"`
	Multi       bool     `json:"multi,omitempty"`
}

func cmdTransports(args []string) int {
	var asJSON bool
	positional, err := splitFlags(args, func(fs *flag.FlagSet) {
		fs.BoolVar(&asJSON, "json", false, "print JSON")
	})
	if err != nil {
		return 2
	}
	filter := ""
	if len(positional) > 0 {
		filter = strings.Join(positional, " ")
	}

	rows := make([]transportsRow, 0, len(app.AllDescriptors()))
	for _, d := range app.AllDescriptors() {
		if filter != "" && d.Kind != filter {
			continue
		}
		row := transportsRow{
			Kind:        d.Kind,
			DisplayName: d.DisplayName,
			Engine:      d.Engine,
			DomainField: d.DomainField,
			Scheme:      d.DefaultScheme,
			Multi:       d.Caps.Multi != nil,
		}
		if d.Engine != "" {
			row.EngineName = app.EngineName(d.Engine)
		}
		for _, f := range d.ClientFields() {
			row.Fields = append(row.Fields, f.Key)
		}
		rows = append(rows, row)
	}
	if filter != "" && len(rows) == 0 {
		fmt.Fprintf(os.Stderr, "transports: unknown transport %q\n", filter)
		return 1
	}
	if asJSON {
		data, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "transports: %v\n", err)
			return 1
		}
		fmt.Println(string(data))
		return 0
	}
	for _, row := range rows {
		head := fmt.Sprintf("%-24s %s", row.Kind, row.DisplayName)
		if row.EngineName != "" {
			head += " [" + row.EngineName + "]"
		}
		if row.Multi {
			head += " (multi)"
		}
		fmt.Println(head)
		if row.DomainField != "" {
			fmt.Printf("    domain field: %s (default scheme %s)\n", row.DomainField, row.Scheme)
		}
		if len(row.Fields) > 0 {
			fmt.Printf("    fields: %s\n", strings.Join(row.Fields, ", "))
		}
	}
	return 0
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func appModeSOCKS5() app.Mode { return app.ModeSOCKS5 }
