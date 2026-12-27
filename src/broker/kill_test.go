package broker

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const killPathEnv = "BROKER_TEST_KILL_PATH"
const killChildEnv = "BROKER_TEST_KILL_CHILD"

func TestKillRecovery(t *testing.T) {
	if os.Getenv(killChildEnv) == "1" {
		runKillChild(t)
		return
	}
	iterations := 5
	if testing.Short() {
		iterations = 2
	}
	for iteration := range iterations {
		t.Run(fmt.Sprintf("iteration=%d", iteration+1), func(t *testing.T) {
			testKillRecoveryIteration(t)
		})
	}
}

func runKillChild(t *testing.T) {
	path := os.Getenv(killPathEnv)
	broker, err := Open(context.Background(), Options{
		Path: path, SyncInterval: 200 * time.Millisecond, MaxPending: 100000,
		Subscriptions: []Subscription{{Pipeline: "worker", Topic: "events"}},
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	consumer, err := broker.Consumer("worker", "events")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	var outputMu sync.Mutex
	writeRecord := func(kind, body string) {
		outputMu.Lock()
		defer outputMu.Unlock()
		if _, err := fmt.Fprintf(os.Stdout, "%s %s\n", kind, body); err != nil {
			os.Exit(2)
		}
	}
	var sequence atomic.Uint64
	for range 16 {
		go func() {
			for {
				body := fmt.Sprintf("%d-%d", os.Getpid(), sequence.Add(1))
				if err := broker.Publish(context.Background(), "events", []byte(body), 0); err != nil {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(2)
				}
				writeRecord("P", body)
			}
		}()
	}
	go func() {
		for {
			delivery, err := consumer.Receive(context.Background())
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			body := string(delivery.Body)
			writeRecord("C", body)
			if err := delivery.Ack(context.Background()); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
	}()
	select {}
}

func testKillRecoveryIteration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	//nolint:gosec // runs this test binary with a fixed filter
	cmd := exec.Command(os.Args[0], "-test.run=^TestKillRecovery$")
	cmd.Env = append(os.Environ(), killChildEnv+"=1", killPathEnv+"="+path)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	records := make(chan string, 4096)
	scanErrors := make(chan error, 1)
	go func() {
		defer close(records)
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 1024), 4096)
		for scanner.Scan() {
			records <- scanner.Text()
		}
		scanErrors <- scanner.Err()
	}()
	published := make(map[string]struct{})
	confirmed := make(map[string]struct{})
	readRecord := func(line string) {
		kind, body, ok := strings.Cut(line, " ")
		if !ok {
			return
		}
		switch kind {
		case "P":
			published[body] = struct{}{}
		case "C":
			confirmed[body] = struct{}{}
		}
	}
	for len(published) < 500 {
		line, ok := <-records
		if !ok {
			t.Fatalf("child stopped before 500 publishes: %s", stderr.String())
		}
		readRecord(line)
	}
	timer := time.NewTimer(time.Duration(rand.Intn(50)+1) * time.Millisecond) // #nosec G404 -- random kill point
	wait := timer.C
	for wait != nil {
		select {
		case line, ok := <-records:
			if ok {
				readRecord(line)
			} else {
				timer.Stop()
				t.Fatalf("child stopped before kill: %s", stderr.String())
			}
		case <-timer.C:
			timer.Stop()
			wait = nil
		}
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	_ = cmd.Wait()
	for line := range records {
		readRecord(line)
	}
	if err := <-scanErrors; err != nil {
		t.Fatalf("read child output: %v", err)
	}

	broker, err := Open(context.Background(), Options{
		Path: path, SyncInterval: 200 * time.Millisecond,
		Subscriptions: []Subscription{{Pipeline: "worker", Topic: "events"}},
	})
	if err != nil {
		t.Fatalf("reopen after kill: %v; child stderr: %s", err, stderr.String())
	}
	consumer, err := broker.Consumer("worker", "events")
	if err != nil {
		t.Fatal(err)
	}
	pending := broker.Stats().Queues["worker/events"].Pending
	delivered, redeliveries := 0, 0
	recovered := make(map[string]struct{}, pending)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for range pending {
		delivery, err := consumer.Receive(ctx)
		if err != nil {
			t.Fatalf("receive recovered event: %v", err)
		}
		recovered[string(delivery.Body)] = struct{}{}
		delivered++
		if delivery.Attempt > 1 {
			redeliveries++
		}
		if err := delivery.Ack(ctx); err != nil {
			t.Fatalf("ack recovered event: %v", err)
		}
	}
	if err := broker.Close(); err != nil {
		t.Fatal(err)
	}
	lost := 0
	for body := range published {
		if _, ok := confirmed[body]; ok {
			continue
		}
		if _, ok := recovered[body]; !ok {
			lost++
		}
	}
	t.Logf("confirmed=%d delivered=%d redelivery=%d lost=%d", len(confirmed), delivered, redeliveries, lost)
	if lost != 0 {
		t.Fatalf("%d published bodies were neither confirmed nor recovered", lost)
	}
}
