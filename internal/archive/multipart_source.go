package archive

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const MultipartSourcePrefix = "cryo-multipart:"

// OpenMultipartSource reads frozen part IDs in order and holds only one part
// file open at a time. The archive service verifies the final digest and size.
func OpenMultipartSource(path string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var parts []string
	if err = json.NewDecoder(io.LimitReader(f, 1<<20)).Decode(&parts); err != nil {
		return nil, err
	}
	if len(parts) == 0 || len(parts) > 10000 {
		return nil, errors.New("invalid multipart manifest length")
	}
	for _, part := range parts {
		if !uuidPattern.MatchString(part) {
			return nil, errors.New("invalid multipart part identity")
		}
	}
	return &multipartReader{dir: filepath.Dir(path), parts: parts}, nil
}

type multipartReader struct {
	dir     string
	parts   []string
	current *os.File
}

func (r *multipartReader) Read(p []byte) (int, error) {
	for {
		if r.current == nil {
			if len(r.parts) == 0 {
				return 0, io.EOF
			}
			f, err := os.Open(filepath.Join(r.dir, r.parts[0]))
			if err != nil {
				return 0, fmt.Errorf("open frozen part: %w", err)
			}
			r.current = f
			r.parts = r.parts[1:]
		}
		n, err := r.current.Read(p)
		if !errors.Is(err, io.EOF) {
			return n, err
		}
		f := r.current
		r.current = nil
		if err = f.Close(); err != nil {
			return n, err
		}
		if n > 0 {
			return n, nil
		}
	}
}
func (r *multipartReader) Close() error {
	if r.current == nil {
		return nil
	}
	f := r.current
	r.current = nil
	r.parts = nil
	return f.Close()
}
