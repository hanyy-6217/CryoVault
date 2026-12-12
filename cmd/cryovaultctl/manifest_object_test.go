package main

import (
	"strings"
	"testing"
)

func TestObjectEvidenceRejectsAmbiguousAndInvalidFields(t *testing.T) {
	const valid = `{"bucket_id":"bucket-D","object_key":"a/8=","version_id":"version-O","copy_slot":1,` +
		`"length":10,"sha256":"936a185caaa266bb9cbe981e9e05cb78cd732b0b3280eb944412bb6f8f8f07af","chunk_ordinals":[13,12]}`
	if object, err := readManifestObjectEvidence(strings.NewReader(valid)); err != nil || len(object.ChunkOrdinals) != 2 ||
		object.ChunkOrdinals[0] != 13 || string(object.ObjectKey) != "k\xff" {
		t.Fatalf("decode object evidence: %+v, %v", object, err)
	}
	for _, tc := range []struct{ before, after, diagnostic string }{
		{`"copy_slot":1,`, "", "missing object evidence fields: copy_slot"},
		{`"copy_slot":1`, `"copy_slot":1,"copy_slot":2`, "duplicate object evidence field"},
		{`[13,12]`, `[null,12]`, "chunk ordinal 0 must not be null"},
		{`"a/8="`, `"a/8"`, "canonical Base64"},
		{"936a", "936A", "lowercase SHA-256"},
	} {
		input := strings.Replace(valid, tc.before, tc.after, 1)
		if _, err := readManifestObjectEvidence(strings.NewReader(input)); err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
			t.Fatalf("expected %q, got %v", tc.diagnostic, err)
		}
	}
}
