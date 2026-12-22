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
	var bucket string // rudder storage has one
	var folders []string
	for _, location := range locations {
		s3Location := location
		if !strings.HasPrefix(location, "s3://") { // redshift passes load files as they are in its manifest
			s3Location, _ = GetS3Location(location)
		}
		s3Location, err := url.PathUnescape(s3Location)
		if err != nil {
			return "", fmt.Errorf("s3 read policy: unescaping location: %w", err)
		}
		locationBucket, key, _ := strings.Cut(strings.TrimPrefix(s3Location, "s3://"), "/")
		folder := path.Dir(key)
		if locationBucket == "" || (bucket != "" && locationBucket != bucket) || !strings.Contains(folder, "/") {
			return "", fmt.Errorf("s3 read policy: cannot limit credentials to the folder of %q", location)
		}
		bucket = locationBucket
		folders = append(folders, policyLiteral.Replace(folder)) // table names come from event names
	}
	folders = lo.Uniq(folders)
	// snowflake lists a folder without the slash; reads stay in it
	prefixes := lo.Map(folders, func(folder string, _ int) string { return folder + "*" })
	objects := lo.Map(folders, func(folder string, _ int) string { return "arn:aws:s3:::" + bucket + "/" + folder + "/*" })
	policy, err := jsonrs.Marshal(map[string]any{
		"Version": "2012-10-17",
		"Statement": []map[string]any{
			{
				"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::" + bucket,
				"Condition": map[string]any{"StringLike": map[string]any{"s3:prefix": prefixes}},
			},
			{"Effect": "Allow", "Action": []string{"s3:GetObject", "s3:GetObjectVersion"}, "Resource": objects},
			{"Effect": "Allow", "Action": "s3:GetBucketLocation", "Resource": "arn:aws:s3:::" + bucket},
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
		if r < 0x80 {
			b.WriteRune(r)
			continue
		}
		for _, unit := range utf16.Encode([]rune{r}) { // two units past U+FFFF, as JSON writes them
			fmt.Fprintf(&b, `\u%04x`, unit)
		}
	}
	return b.String()
}
