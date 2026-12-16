//go:build windows

package cli

import "errors"

var errUnsupported = errors.New("the CLI runner response needs file descriptor 3, which this platform does not provide")

func respond(Message) error {
	return errUnsupported
}
