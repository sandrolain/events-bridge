package connectors

import (
	"errors"
	"strings"
	"testing"
)

func TestFaultGuardRecoverAndFailUseGenericErrors(t *testing.T) {
	var reported error
	var guard FaultGuard
	guard.SetFaultHandler(func(err error) { reported = err })
	if guard.faultHandler() == nil {
		t.Fatal("fault handler was not set")
	}

	func() {
		defer guard.Recover("receive event")
		panic("private value")
	}()
	if reported == nil || strings.Contains(reported.Error(), "private value") {
		t.Fatalf("Recover() handler error = %v, want generic fault", reported)
	}

	reported = nil
	guard.Fail("write event", errors.New("private error"))
	if reported == nil || strings.Contains(reported.Error(), "private error") {
		t.Fatalf("Fail() handler error = %v, want generic fault", reported)
	}
}

func TestFaultGuardWithoutHandlerReraisesAndFailReturns(t *testing.T) {
	var guard FaultGuard
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		defer guard.Recover("receive event")
		panic("panic value")
	}()
	if recovered != "panic value" {
		t.Fatalf("recovered value = %v, want original panic", recovered)
	}
	guard.Fail("write event", errors.New("failure"))
}
