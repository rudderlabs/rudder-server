package warehouseutils

import (
	"errors"
	"fmt"
	"path/filepath"
)

var ErrPathOutsideBaseDir = errors.New("path is outside the base directory")

// SafeJoin joins name to baseDir and returns ErrPathOutsideBaseDir if the result is not inside baseDir.
func SafeJoin(baseDir, name string) (string, error) {
	path := filepath.Join(baseDir, name)
	rel, err := filepath.Rel(baseDir, path)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return "", fmt.Errorf("%w: %q", ErrPathOutsideBaseDir, name)
	}
	return path, nil
}
