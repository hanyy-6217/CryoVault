package main

import (
	"bytes"
	"strings"
	"testing"

	"cryovault/internal/safety"
)

func TestRecoveryDocumentRejectsAmbiguousFields(t *testing.T) {
	tests := []struct {
		name, document, problem string
	}{
		{"same key", `{"Request":{},"Request":{},"Votes":[]}`, "duplicate JSON field"},
		{"case-folded", `{"Request":{"StopID":"one","stopid":"two"},"Votes":[]}`, "duplicate JSON field"},
		{"escaped", `{"Request":{"Fence":{"Epoch":1,"\u0045poch":2}},"Votes":[]}`, "duplicate JSON field"},
		{"Unicode fold", `{"Request":{"Scope":"one","ſcope":"two"},"Votes":[]}`, "duplicate JSON field"},
		{"nested array", `{"Request":{},"Votes":[{"Principal":"a","principal":"b"}]}`, "duplicate JSON field"},
		{"invalid UTF-8", "{\"Request\":{\"Reason\":\"\xff\"},\"Votes\":[]}", "valid UTF-8"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := readRecoveryDocument[signedRecoveryInput](strings.NewReader(test.document), "signed recovery request")
			if err == nil || !strings.Contains(err.Error(), test.problem) {
				t.Fatalf("got %v, want %q", err, test.problem)
			}
		})
	}
}

func TestRecoveryVotePayloadPreservesUnambiguousInput(t *testing.T) {
	const document = `{"ID":"r","StopID":"s","Scope":"cluster","Fence":{"Incarnation":"inc","Epoch":1},"DeviceSHA256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","UnknownOperationsSHA256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","Reason":"已核验","ExpiresAt":9999999999}`
	request, err := readEvidence[safety.RecoveryRequest](strings.NewReader(document), "recovery request")
	if err != nil {
		t.Fatal(err)
	}
	got, err := safetyRecoveryVotePayload([]string{"--principal", "operator"}, strings.NewReader(document))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.([]byte), safety.RecoveryVotePayload(request, "operator")) {
		t.Fatal("valid input changed its signing payload")
	}
	ambiguous := strings.Replace(document, `"ID":"r"`, `"ID":"r","id":"other"`, 1)
	_, err = safetyRecoveryVotePayload([]string{"--principal", "operator"}, strings.NewReader(ambiguous))
	if err == nil || !strings.Contains(err.Error(), "duplicate JSON field") {
		t.Fatalf("offline signing got %v, want duplicate JSON field", err)
	}
}
