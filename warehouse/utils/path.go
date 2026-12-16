package warehouseutils

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var ErrPathOutsideBaseDir = errors.New("path is outside the base directory")

// SafeJoin joins name to baseDir and returns ErrPathOutsideBaseDir if the result is not inside baseDir.
func SafeJoin(baseDir, name string) (string, error) {
	baseDir = filepath.Clean(baseDir)
	path := filepath.Join(baseDir, name)
	if !strings.HasPrefix(path, baseDir+string(os.PathSeparator)) {
		return "", fmt.Errorf("%w: %q", ErrPathOutsideBaseDir, name)
	}
	return path, nil
}
