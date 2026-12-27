// Package main implements the ES5/JavaScript connector with security enhancements.
//
// This file provides sandboxing utilities to restrict JavaScript execution and
// prevent malicious scripts from compromising the system.
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
)

// VerifyScriptIntegrity checks if the script matches the expected SHA256 hash.
//
// This prevents execution of modified or tampered scripts by comparing
// the actual hash with the expected one from configuration.
//
// Parameters:
//   - script: The JavaScript source code to verify
//   - expectedHash: The expected SHA256 hash in hex format
//
// Returns:
//   - error: nil if hash matches, error otherwise
func VerifyScriptIntegrity(script []byte, expectedHash string) error {
	actualHash := sha256.Sum256(script)
	actualHashHex := hex.EncodeToString(actualHash[:])

	if actualHashHex != expectedHash {
		return fmt.Errorf("script integrity check failed: expected %s, got %s", expectedHash, actualHashHex)
	}

	return nil
}

// CreateInterruptChannel creates an interrupt channel for timeout enforcement.
//
// When the channel is closed, the VM will halt execution with an interrupt error.
// This provides a hard stop mechanism for runaway scripts.
//
// Returns:
//   - chan struct{}: The interrupt channel to pass to vm.Interrupt()
func CreateInterruptChannel() chan struct{} {
	return make(chan struct{})
}
