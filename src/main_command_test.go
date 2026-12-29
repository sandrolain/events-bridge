package main

import (
	"os"
	"testing"

	"github.com/sandrolain/events-bridge/src/config"
	"github.com/stretchr/testify/require"
)

func TestParseCommand(t *testing.T) {
	for _, test := range []struct {
		args    []string
		command string
		fails   bool
	}{
		{args: nil},
		{args: []string{"--validate"}},
		{args: []string{"--config-file-path", "config.yaml"}},
		{args: []string{"function-manager"}, command: functionManagerCommand},
		{args: []string{"function-manager", "--config-file-path=config.yaml", "--validate"}, command: functionManagerCommand},
		{args: []string{"function-manger"}, fails: true},
		{args: []string{"Function-Manager"}, fails: true},
		{args: []string{"serve", "--validate"}, fails: true},
		{args: []string{""}, fails: true},
		{args: []string{"--config-file-path", "config.yaml", "function-manager"}, fails: true},
		{args: []string{"function-manager", "function-manager"}, fails: true},
	} {
		command, err := parseCommand(test.args)
		require.Equal(t, test.command, command, test.args)
		if test.fails {
			require.ErrorContains(t, err, functionManagerCommand, test.args)
			continue
		}
		require.NoError(t, err, test.args)
	}
}

func TestParseCommandRefusesUnknownFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--validat"},
		{"--validate=true"},
		{"--validate", "extra"},
		{"--config-file", "config.yaml"},
		{"function-manager", "--validat"},
	} {
		_, err := parseCommand(args)
		require.ErrorContains(t, err, "unknown argument", args)
	}
	for _, args := range [][]string{
		{"--config-content", "--validat", "--validate"}, // the second argument is a value
		{"--config-file-path=config.yaml", "--config-format", "yaml"},
	} {
		_, err := parseCommand(args)
		require.NoError(t, err, args)
	}
}

func TestFlagsWorkAfterTheCommand(t *testing.T) {
	previous := os.Args
	t.Cleanup(func() { os.Args = previous })
	os.Args = []string{"events-bridge", functionManagerCommand, "--config-content", "source: {type: git}", "--config-format", "yaml", "--validate"}
	cfg, validateOnly, err := config.LoadConfigWithMode()
	require.NoError(t, err)
	require.True(t, validateOnly)
	require.Equal(t, "git", cfg.Source.Type)
}
