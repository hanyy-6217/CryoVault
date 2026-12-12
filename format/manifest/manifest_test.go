package manifest_test

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"os"
	"strings"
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

func TestSharedWireCompatibility(t *testing.T) {
	raw := goldenPage(t)
	table, err := os.Open("testdata/v1-wire-cases.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	scanner := bufio.NewScanner(table)
	var count int
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 4 || !bytes.Contains(raw, []byte(fields[2])) {
			t.Fatalf("invalid shared wire vector %q", line)
		}
		count++
		t.Run(fields[0], func(t *testing.T) {
			input := bytes.Replace(raw, []byte(fields[2]), []byte(fields[3]), 1)
			page, err := manifest.Decode(bytes.NewReader(input))
			if fields[1] == "reject" {
				if err == nil {
					t.Fatal("shared malformed input was accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if key := hex.EncodeToString(page.Members[0].ObjectKey); key != fields[1] {
				t.Fatalf("decoded key %q does not match %q", key, fields[1])
			}
			if encoded, err := manifest.Encode(page); err != nil || !bytes.Equal(encoded, input) {
				t.Fatalf("canonical round trip changed a shared accepted vector: %v", err)
			}
		})
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if count == 0 {
		t.Fatal("no shared wire vectors")
	}
}

func TestDecodeRejectsEveryTruncatedGoldenPrefix(t *testing.T) {
	for _, name := range []string{"v1-page.json", "v1-page-next.json"} {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile("testdata/" + name)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := manifest.Decode(bytes.NewReader(data)); err != nil {
				t.Fatalf("full fixture failed: %v", err)
			}
			for end := range len(data) {
				if _, err := manifest.Decode(bytes.NewReader(data[:end])); err == nil {
					t.Fatalf("accepted %d-byte prefix of %d", end, len(data))
				}
			}
		})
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
