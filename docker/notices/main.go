// Command notices writes the licence and notice texts of the Go modules and of the standard
// library that a build links. The image build runs it with the same package patterns as the
// build, so the output lists what the binaries contain.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "notices:", err)
		os.Exit(1)
	}
}

// run takes the package patterns as arguments. The build environment (GOOS, GOARCH,
// CGO_ENABLED, GOFLAGS) is inherited by go list, so the list matches the build.
func run(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("notices", flag.ContinueOnError)
	dir := fs.String("dir", ".", "module directory where go list runs")
	out := fs.String("out", "-", "output file, or - for standard output")
	title := fs.String("title", "Third-party notices for Go modules", "first line of the output")
	vendor := fs.Bool("vendor", false, "read module sources from the vendor directory of -dir")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		return errors.New("usage: notices [-dir DIR] [-out FILE] [-title TEXT] PACKAGE [PACKAGE ...]")
	}

	pkgs, err := listPackages(*dir, fs.Args())
	if err != nil {
		return err
	}
	if *vendor {
		if err := locateVendored(pkgs, *dir); err != nil {
			return err
		}
	}
	goroot, goversion, err := goEnv(*dir)
	if err != nil {
		return err
	}
	srcs, err := collectSources(pkgs, goroot, goversion)
	if err != nil {
		return err
	}

	var buf bytes.Buffer
	if err := render(&buf, *title, srcs); err != nil {
		return err
	}
	if *out == "-" {
		_, err = stdout.Write(buf.Bytes())
		return err
	}
	return os.WriteFile(*out, buf.Bytes(), 0o644) //nolint:gosec // The notices are public licence texts that the image serves to every user.
}
