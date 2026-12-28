//go:build darwin || freebsd || linux

package subprocess

import (
	"os/exec"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func startSleep(t *testing.T, group int) *exec.Cmd {
	t.Helper()
	cmd := exec.Command("sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: group}
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd
}

// An exited process stays in its group until its parent collects it. Such a group has nothing to stop.
func TestCleanupIgnoresGroupOfExitedProcesses(t *testing.T) {
	leader := startSleep(t, 0)
	member := startSleep(t, leader.Process.Pid)
	require.NoError(t, member.Process.Kill())
	require.NoError(t, leader.Process.Kill())
	require.Error(t, leader.Wait())

	// The member is not collected before the cleanup. It may need a moment to exit.
	for range 20 {
		require.NoError(t, Cleanup(leader))
	}
}

func TestCleanupStopsRemainingGroupMembers(t *testing.T) {
	leader := startSleep(t, 0)
	member := startSleep(t, leader.Process.Pid)
	require.NoError(t, leader.Process.Kill())
	require.Error(t, leader.Wait())

	require.NoError(t, Cleanup(leader))
	var exit *exec.ExitError
	require.ErrorAs(t, member.Wait(), &exit)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok)
	require.Equal(t, syscall.SIGKILL, status.Signal())
}
