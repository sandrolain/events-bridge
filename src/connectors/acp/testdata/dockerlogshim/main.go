package main

import (
	"fmt"
	"os"
	"strings"
	"syscall"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "Docker binary path is required")
		os.Exit(2)
	}
	args, err := os.ReadFile(os.Args[0] + ".args")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read Docker shim config: %v\n", err)
		os.Exit(2)
	}
	values := strings.SplitN(string(args), "\n", 2)
	if len(values) != 2 || values[0] == "" {
		fmt.Fprintln(os.Stderr, "Docker shim config is invalid")
		os.Exit(2)
	}
	dockerBinary, logPath := values[0], strings.TrimSpace(values[1])
	arguments := os.Args[1:]
	for _, arg := range arguments {
		if arg == "run" {
			logFile, openErr := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o600)
			if openErr != nil {
				fmt.Fprintf(os.Stderr, "open Docker stderr capture: %v\n", openErr)
				os.Exit(2)
			}
			if dupErr := syscall.Dup2(int(logFile.Fd()), 2); dupErr != nil {
				fmt.Fprintf(os.Stderr, "redirect Docker stderr capture: %v\n", dupErr)
				os.Exit(2)
			}
			_ = logFile.Close()
			break
		}
	}
	if err := syscall.Exec(dockerBinary, append([]string{dockerBinary}, arguments...), os.Environ()); err != nil {
		fmt.Fprintf(os.Stderr, "exec Docker CLI: %v\n", err)
		os.Exit(127)
	}
}
