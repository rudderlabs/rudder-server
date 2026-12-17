package warehouseutils

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"

	"github.com/rudderlabs/rudder-go-kit/jsonrs"
)

// maxS3ScopeFolders bounds the folders of a scope. STS refuses session policies over a size it does not
// publish exactly, so a scope with more folders is first narrowed to their parents (see policy).
const maxS3ScopeFolders = 10

// S3ReadScope is what credentials that leave the process may read: the folders holding the objects of one
// warehouse command. Credentials minted for RudderStack-owned identities (rudder storage, the S3 copy user)
// are sent to a host the workspace chooses, so they must not reach any other workspace's objects.
type S3ReadScope struct {
	folders map[string][]string // bucket -> folder keys, without a trailing slash
}

// NewS3ReadScope returns the scope that reads the folders holding objectLocations. A location is an S3 object
// URL in any form the warehouse code uses: https (virtual-hosted or path style), s3://, s3a:// or s3n://.
func NewS3ReadScope(objectLocations ...string) (S3ReadScope, error) {
	if len(objectLocations) == 0 {
		return S3ReadScope{}, errors.New("s3 read scope: no object locations")
	}
	scope := S3ReadScope{folders: map[string][]string{}}
	for _, location := range objectLocations {
		bucket, key, err := parseS3ObjectLocation(location)
		if err != nil {
			return S3ReadScope{}, fmt.Errorf("s3 read scope: %w", err)
		}
		folder := path.Dir(key)
		if folder == "." || folder == "/" || folder == "" {
			// Granting a folder-less object would mean granting the whole bucket.
			return S3ReadScope{}, fmt.Errorf("s3 read scope: object %q of bucket %q is not in a folder", key, bucket)
		}
		if !slices.Contains(scope.folders[bucket], folder) {
			scope.folders[bucket] = append(scope.folders[bucket], folder)
		}
	}
	return scope, nil
}

func parseS3ObjectLocation(location string) (bucket, key string, err error) {
	if s3Location, _ := GetS3Location(location); s3Location != "" {
		location = s3Location
	}
	u, err := url.Parse(location)
	if err != nil {
		return "", "", fmt.Errorf("parsing location: %w", err)
	}
	switch u.Scheme {
	case "s3", "s3a", "s3n":
		bucket, key = u.Host, strings.TrimPrefix(u.Path, "/")
	case "http", "https":
		// Not an AWS hostname (those were rewritten above): a path-style URL of an S3-compatible endpoint.
		// Whatever the tenant configures, every folder of a scope ends in segments the server generates (its
		// own source ID, a load generation, a random validation folder), so a misread can only deny the load.
		bucket, key, _ = strings.Cut(strings.TrimPrefix(u.Path, "/"), "/")
	default:
		return "", "", fmt.Errorf("location %q is not an s3 object", location)
	}
	if bucket == "" || key == "" {
		return "", "", fmt.Errorf("location %q is not an s3 object", location)
	}
	// The key goes into a policy, where * and ? are wildcards and ${...} is a policy variable. A prefix
	// from destination config (the copy user's bucket) must not widen the grant with them.
	if strings.ContainsAny(bucket+key, "*?$") {
		return "", "", fmt.Errorf("location %q has characters that are special in IAM policies", location)
	}
	return bucket, key, nil
}

type iamPolicy struct {
	Version   string         `json:"Version"`
	Statement []iamStatement `json:"Statement"`
}

type iamStatement struct {
	Effect    string                         `json:"Effect"`
	Action    []string                       `json:"Action"`
	Resource  []string                       `json:"Resource"`
	Condition map[string]map[string][]string `json:"Condition,omitempty"`
}

// policy is the session policy of the scope. Session policies only ever narrow what the identity's own
// policies allow, so the kms statement grants nothing the identity cannot already do; it keeps loads from
// buckets encrypted with SSE-KMS working.
func (s S3ReadScope) policy() (string, error) {
	if len(s.folders) == 0 {
		return "", errors.New("s3 read scope: empty")
	}
	folders := s.folders
	if countFolders(folders) > maxS3ScopeFolders {
		folders = parentFolders(folders)
	}
	if n := countFolders(folders); n > maxS3ScopeFolders {
		return "", fmt.Errorf("s3 read scope: %d folders, at most %d", n, maxS3ScopeFolders)
	}

	buckets := make([]string, 0, len(folders))
	for bucket := range folders {
		buckets = append(buckets, bucket)
	}
	slices.Sort(buckets)

	p := iamPolicy{Version: "2012-10-17"}
	var objects, bucketARNs []string
	for _, bucket := range buckets {
		bucketARN := "arn:aws:s3:::" + bucket
		bucketARNs = append(bucketARNs, bucketARN)
		var prefixes []string
		for _, folder := range folders[bucket] {
			objects = append(objects, bucketARN+"/"+folder+"/*")
			// Redshift lists a folder path as given (no slash), Snowflake, Databricks and ClickHouse with one.
			prefixes = append(prefixes, folder, folder+"/*")
		}
		p.Statement = append(p.Statement, iamStatement{
			Effect:    "Allow",
			Action:    []string{"s3:ListBucket"},
			Resource:  []string{bucketARN},
			Condition: map[string]map[string][]string{"StringLike": {"s3:prefix": prefixes}},
		})
	}
	p.Statement = append(p.Statement,
		iamStatement{Effect: "Allow", Action: []string{"s3:GetObject", "s3:GetObjectVersion"}, Resource: objects},
		iamStatement{Effect: "Allow", Action: []string{"s3:GetBucketLocation"}, Resource: bucketARNs},
		iamStatement{Effect: "Allow", Action: []string{"kms:Decrypt"}, Resource: []string{"*"}},
	)
	b, err := jsonrs.Marshal(p)
	if err != nil {
		return "", fmt.Errorf("s3 read scope: marshalling policy: %w", err)
	}
	return string(b), nil
}

func countFolders(folders map[string][]string) (n int) {
	for _, f := range folders {
		n += len(f)
	}
	return n
}

// parentFolders narrows folders to their parents. Load files of one table and source share a parent
// (rudder-warehouse-load-objects/<table>/<sourceID>/), so the scope still holds only that source's objects.
// A parent at the top of the bucket would grant the whole bucket, so such a folder is kept as it is.
func parentFolders(folders map[string][]string) map[string][]string {
	parents := make(map[string][]string, len(folders))
	for bucket, fs := range folders {
		for _, folder := range fs {
			parent := path.Dir(folder)
			if parent == "." || !strings.Contains(parent, "/") {
				parent = folder
			}
			if !slices.Contains(parents[bucket], parent) {
				parents[bucket] = append(parents[bucket], parent)
			}
		}
	}
	return parents
}
