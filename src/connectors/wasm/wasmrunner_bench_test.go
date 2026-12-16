package main

import (
	"context"
	"testing"
	"time"

	"github.com/sandrolain/events-bridge/src/message"
)

func BenchmarkWasmRunnerProcess(b *testing.B) {
	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		b.Fatalf(errMsgCreateRunner, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			b.Errorf(msgErrClosingRunner, err)
		}
	}()

	wasmRunner, ok := runner.(*WasmRunner)
	if !ok {
		b.Fatal("failed to cast runner to WasmRunner")
	}
	msg := createTestMessage()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := wasmRunner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
			b.Fatalf(errMsgProcessReturned, err)
		}
	}
}

func BenchmarkWasmRunnerProcessParallel(b *testing.B) {
	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	runner, err := NewRunner(cfg)
	if err != nil {
		b.Fatalf(errMsgCreateRunner, err)
	}
	defer func() {
		if err := runner.Close(); err != nil {
			b.Errorf(msgErrClosingRunner, err)
		}
	}()

	wasmRunner, ok := runner.(*WasmRunner)
	if !ok {
		b.Fatal("failed to cast runner to WasmRunner")
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		msg := createTestMessage()
		for pb.Next() {
			if err := wasmRunner.Process(context.Background(), message.NewRunnerInput(msg)); err != nil {
				b.Errorf(errMsgProcessReturned, err)
			}
		}
	})
}

func BenchmarkWasmRunnerCreation(b *testing.B) {
	cfg := &RunnerConfig{
		Path:    getTestAssetPath(testWasmFile),
		Timeout: 5 * time.Second,
		Format:  "evbf",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runner, err := NewRunner(cfg)
		if err != nil {
			b.Fatalf(errMsgCreateRunner, err)
		}
		if err := runner.Close(); err != nil {
			b.Logf("failed to close runner: %v", err)
		}
	}
}
