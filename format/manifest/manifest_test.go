package manifest_test

import (
	"bytes"
	"os"
	"testing"

	"cryovault/format/manifest"
)

func TestDecodeGoldenPagePreservesOpaqueKeyBytes(t *testing.T) {
	raw := goldenPage(t)
	page, err := manifest.Decode(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if page.AttemptID != "attempt-B" || page.VolumeGeneration != 7 ||
		len(page.Members) != 2 || !bytes.Equal(page.Members[0].ObjectKey, []byte("/leaf\xff")) {
		t.Fatalf("decoded page differs from the independent fixture: %+v", page)
	}
	encoded, err := manifest.Encode(page)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, raw) {
		t.Fatal("encoding differs from the independent fixture")
	}
}

func TestDecodeRejectsUnsupportedOrAmbiguousMedia(t *testing.T) {
	raw := goldenPage(t)
	for name, input := range map[string][]byte{
		"future version":    bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":2`), 1),
		"duplicate key":     bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1),
		"truncated":         raw[:len(raw)-10],
		"trailing bytes":    append(append([]byte(nil), raw...), ' '),
		"bad extent":        bytes.Replace(raw, []byte(`"offset":1048576`), []byte(`"offset":18446744073709551615`), 1),
		"duplicate ordinal": bytes.Replace(raw, []byte(`"ordinal":13`), []byte(`"ordinal":12`), 1),
		"uint64 overflow":   bytes.Replace(raw, []byte(`"offset":1048576`), []byte(`"offset":18446744073709551616`), 1),
		"uint32 overflow":   bytes.Replace(raw, []byte(`"page_number":9`), []byte(`"page_number":4294967296`), 1),
		"extra field":       bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"unknown":0`), 1),
		"noncanonical key":  bytes.Replace(raw, []byte(`L2xlYWb/`), []byte(`YR==`), 1),
		"long key":          bytes.Replace(raw, []byte(`L2xlYWb/`), bytes.Repeat([]byte{'A'}, 1368), 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := manifest.Decode(bytes.NewReader(input)); err == nil {
				t.Fatal("invalid manifest was accepted")
			}
		})
	}
}

func TestDecodeAcceptsCanonicalPaddedObjectKey(t *testing.T) {
	raw := bytes.Replace(goldenPage(t), []byte(`L2xlYWb/`), []byte(`YQ==`), 1)
	page, err := manifest.Decode(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(page.Members[0].ObjectKey, []byte("a")) {
		t.Fatalf("unexpected key bytes %x", page.Members[0].ObjectKey)
	}
}

func goldenPage(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/v1-page.json")
	if err != nil {
		t.Fatal(err)
	}
	return data
}
