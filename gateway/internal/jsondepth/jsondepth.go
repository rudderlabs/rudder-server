// Package jsondepth measures how deeply a JSON document nests objects and arrays.
package jsondepth

// Exceeds reports whether data nests objects and arrays deeper than maxDepth, a top-level object or array being at
// depth 1. A maxDepth of zero or less means no limit. It scans the bytes once and does not validate the JSON.
func Exceeds(data []byte, maxDepth int) bool {
	if maxDepth <= 0 {
		return false
	}
	var depth int
	var inString, escaped bool
	for _, c := range data {
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth > maxDepth {
				return true
			}
		case '}', ']':
			depth--
		}
	}
	return false
}
