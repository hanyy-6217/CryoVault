package archive

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

var sigV4 = regexp.MustCompile(`^AWS4-HMAC-SHA256 Credential=([^/, ]+)/([0-9]{8})/([^/, ]+)/s3/aws4_request,\s*SignedHeaders=([a-z0-9;-]+),\s*Signature=([a-f0-9]{64})$`)

func verifyS3(r *http.Request, c GatewayConfig, now time.Time) (string, error) {
	fail := apiError(403, "SignatureDoesNotMatch", "Invalid or expired S3 signature.")
	match := sigV4.FindStringSubmatch(r.Header.Get("Authorization"))
	if match == nil || match[1] != c.AccessKey || match[3] != c.Region {
		return "", fail
	}
	stamp := r.Header.Get("X-Amz-Date")
	parsed, err := time.Parse("20060102T150405Z", stamp)
	if err != nil || stamp[:8] != match[2] || parsed.Before(now.Add(-15*time.Minute)) || parsed.After(now.Add(15*time.Minute)) {
		return "", fail
	}
	headers := strings.Split(match[4], ";")
	if !slices.IsSorted(headers) || !slices.Contains(headers, "host") || !slices.Contains(headers, "x-amz-date") {
		return "", fail
	}
	if r.Header.Get("X-Cryo-Idempotency-Key") != "" && !slices.Contains(headers, "x-cryo-idempotency-key") {
		return "", fail
	}
	if r.Method == http.MethodPut && r.Header.Get("Content-Type") != "" && !slices.Contains(headers, "content-type") {
		return "", fail
	}
	payload := r.Header.Get("X-Amz-Content-Sha256")
	if len(payload) != 64 {
		if payload != "UNSIGNED-PAYLOAD" || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
			return "", fail
		}
	} else if sum, err := hex.DecodeString(payload); err != nil || hex.EncodeToString(sum) != payload {
		return "", fail
	}
	var canonical strings.Builder
	for i, name := range headers {
		if name == "" || (i > 0 && headers[i-1] == name) {
			return "", fail
		}
		vals := r.Header.Values(name)
		if name == "host" {
			vals = []string{r.Host}
		}
		if name == "content-length" && len(vals) == 0 && r.ContentLength >= 0 {
			vals = []string{r.Header.Get("Content-Length")}
		}
		if len(vals) == 0 || vals[0] == "" {
			return "", fail
		}
		canonical.WriteString(name + ":")
		for j, val := range vals {
			if j > 0 {
				canonical.WriteByte(',')
			}
			canonical.WriteString(strings.Join(strings.Fields(val), " "))
		}
		canonical.WriteByte('\n')
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return "", fail
	}
	var pairs []string
	for name, values := range query {
		for _, value := range values {
			pairs = append(pairs, awsEscape(name)+"="+awsEscape(value))
		}
	}
	slices.Sort(pairs)
	canonicalRequest := strings.Join([]string{r.Method, r.URL.EscapedPath(), strings.Join(pairs, "&"),
		canonical.String(), match[4], payload}, "\n")
	digest := sha256.Sum256([]byte(canonicalRequest))
	scope := match[2] + "/" + match[3] + "/s3/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hex.EncodeToString(digest[:])
	key := []byte("AWS4" + c.SecretKey)
	for _, part := range []string{match[2], match[3], "s3", "aws4_request"} {
		key = sign(key, part)
	}
	if !hmac.Equal([]byte(hex.EncodeToString(sign(key, toSign))), []byte(match[5])) {
		return "", fail
	}
	return payload, nil
}

func awsEscape(s string) string { return strings.ReplaceAll(url.QueryEscape(s), "+", "%20") }
func sign(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(value))
	return h.Sum(nil)
}
