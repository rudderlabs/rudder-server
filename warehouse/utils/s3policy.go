package warehouseutils

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"unicode/utf16"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// maxSessionPolicyLen is the longest session policy STS accepts.
const maxSessionPolicyLen = 2048

// policyLiteral makes a policy match * ? and $ in a key as themselves, not as wildcards or a variable.
var policyLiteral = strings.NewReplacer("$", "${$}", "*", "${*}", "?", "${?}")

// s3ReadPolicy returns an IAM session policy that only reads the folders of the given objects, which are the
// folders a COPY reads: all load files of a table in an upload share one generation, so one folder. Identity
// files of a source share one folder across uploads, so their credentials also read the older ones.
func s3ReadPolicy(locations ...string) (string, error) {
	if len(locations) == 0 {
		return "", errors.New("s3 read policy: no object locations")
	}
	var buckets, prefixes, objects []string
	for _, location := range locations {
		s3Location := location
		if !strings.HasPrefix(location, "s3://") { // redshift passes load files as they are in its manifest
			s3Location, _ = GetS3Location(location)
		}
		s3Location, err := url.PathUnescape(s3Location)
		if err != nil {
			return "", fmt.Errorf("s3 read policy: unescaping location: %w", err)
		}
		bucket, key, _ := strings.Cut(strings.TrimPrefix(s3Location, "s3://"), "/")
		folder := path.Dir(key)
		if bucket == "" || !strings.Contains(folder, "/") {
			return "", fmt.Errorf("s3 read policy: cannot limit credentials to the folder of %q", location)
		}
		folder = policyLiteral.Replace(folder) // table names come from event names
		buckets = append(buckets, "arn:aws:s3:::"+bucket)
		prefixes = append(prefixes, folder+"*") // snowflake lists the folder without the slash; reads stay in it
		objects = append(objects, "arn:aws:s3:::"+bucket+"/"+folder+"/*")
	}
	buckets = lo.Uniq(buckets)

	policy, err := jsonrs.Marshal(map[string]any{
		"Version": "2012-10-17",
		"Statement": []map[string]any{
			{
				"Effect": "Allow", "Action": "s3:ListBucket", "Resource": buckets,
				"Condition": map[string]any{"StringLike": map[string]any{"s3:prefix": lo.Uniq(prefixes)}},
			},
			{"Effect": "Allow", "Action": []string{"s3:GetObject", "s3:GetObjectVersion"}, "Resource": lo.Uniq(objects)},
			{"Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": buckets},
			{ // for SSE-KMS objects; only through S3, so it decrypts nothing the reads above do not
				"Effect": "Allow", "Action": "kms:Decrypt", "Resource": "*",
				"Condition": map[string]any{"StringLike": map[string]any{"kms:ViaService": "s3.*.amazonaws.com"}},
			},
		},
	})
	if err != nil {
		return "", fmt.Errorf("s3 read policy: marshalling: %w", err)
	}
	ascii := asciiJSON(string(policy))
	if len(ascii) > maxSessionPolicyLen {
		return "", fmt.Errorf("s3 read policy: %d characters, at most %d are allowed", len(ascii), maxSessionPolicyLen)
	}
	return ascii, nil
}

// asciiJSON escapes every non-ASCII character of a JSON document, as STS takes only Latin-1 policies.
func asciiJSON(document string) string {
	var b strings.Builder
	for _, r := range document {
		switch {
		case r < 0x80:
			b.WriteRune(r)
		case r <= 0xFFFF:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			r1, r2 := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, r1, r2)
		}
	}
	return b.String()
}
