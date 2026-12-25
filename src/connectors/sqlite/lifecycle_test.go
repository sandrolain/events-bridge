package main

import (
	"context"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServiceCanRebuildAfterClose(t *testing.T) {
	baseline := runtime.NumGoroutine()
	cfg := &ServiceConfig{Path: filepath.Join(t.TempDir(), "service.sqlite"), Timeout: time.Second, MaxRows: 10, CleanupInterval: time.Hour}
	for i := 0; i < 3; i++ {
		raw, err := NewService(cfg)
		require.NoError(t, err)
		svc := raw.(*SQLiteService)
		require.NoError(t, svc.Set(context.Background(), "key", []byte("value"), 0))
		value, found, err := svc.Get(context.Background(), "key")
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, []byte("value"), value)
		require.NoError(t, svc.Close())
	}
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, time.Second, 10*time.Millisecond)
}

func TestCleanupLoopReportsPanicAndStops(t *testing.T) {
	service := &SQLiteService{}
	faults := make(chan error, 1)
	service.SetFaultHandler(func(err error) { faults <- err })
	service.wg.Add(1)
	go service.cleanupLoop(context.Background(), time.Millisecond)

	require.Eventually(t, func() bool {
		select {
		case err := <-faults:
			return err != nil
		default:
			return false
		}
	}, time.Second, time.Millisecond)
	service.wg.Wait()
}
