//go:build !linux

package invoke

import (
	"context"
	"fmt"
	"net"
	"os"
)

func connectSocket(ctx context.Context, path string) (net.Conn, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("inspect function socket: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return nil, fmt.Errorf("function socket path is not a socket")
	}

	// Other platforms lack an O_PATH equivalent, so replacement between Lstat and DialContext can race.
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("connect function socket: %w", err)
	}
	return conn, nil
}
