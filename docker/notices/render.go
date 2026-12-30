package main

import (
	"bytes"
	"fmt"
	"io"
	"strings"
)

// render writes the sources in the order given, each with its licence files, after a title.
func render(w io.Writer, title string, srcs []source) error {
	var buf bytes.Buffer
	rule := strings.Repeat("=", 80)
	fmt.Fprintf(&buf, "%s\n\n", title)
	for _, s := range srcs {
		fmt.Fprintf(&buf, "%s\nModule:  %s\nVersion: %s\n%s\n\n", rule, s.Path, s.Version, rule)
		for _, f := range s.Files {
			fmt.Fprintf(&buf, "--- %s\n\n", f.Name)
			buf.Write(f.Text)
			if len(f.Text) == 0 || f.Text[len(f.Text)-1] != '\n' {
				buf.WriteByte('\n')
			}
			buf.WriteByte('\n')
		}
	}
	_, err := w.Write(buf.Bytes())
	return err
}
