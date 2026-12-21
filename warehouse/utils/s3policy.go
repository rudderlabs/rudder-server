package warehouseutils

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"

	"github.com/samber/lo"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// maxSessionPolicyLen is the longest session policy STS accepts.
const maxSessionPolicyLen = 2048

// s3ReadPolicy returns an IAM session policy that only reads the folders two levels above the given objects.
// For everything a load reads, that folder belongs to a single source, or to a single validation:
//
//	<prefix>/rudder-warehouse-load-objects/<table>/<sourceID>/<load>/<file>
//	<prefix>/rudder-redshift-manifests/<sourceID>/<destinationID>/<date>/<table>/<uuid>/<file>
//	<prefix>/rudder-test-payload/<destinationType>/<random>/<date>/<file>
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
		folder := path.Dir(path.Dir(key))
		// * and ? are wildcards in a policy and ${...} is a variable: a configured prefix must not widen it.
		if !strings.Contains(folder, "/") || strings.ContainsAny(s3Location, "*?$") {
			return "", fmt.Errorf("s3 read policy: cannot limit credentials to the folder of %q", location)
		}
		buckets = append(buckets, "arn:aws:s3:::"+bucket)
		prefixes = append(prefixes, folder+"/*")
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
			{"Effect": "Allow", "Action": "kms:Decrypt", "Resource": "*"}, // for SSE-KMS; never exceeds the identity's own permissions
		},
	})
	if err != nil {
		return "", fmt.Errorf("s3 read policy: marshalling: %w", err)
	}
	if len(policy) > maxSessionPolicyLen {
		return "", fmt.Errorf("s3 read policy: %d characters, at most %d are allowed", len(policy), maxSessionPolicyLen)
	}
	return string(policy), nil
}
