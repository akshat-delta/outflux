package flagparsers

import (
	"fmt"
	"strings"
)

// ParseStripPrefix parses a "col=prefix,col2=prefix2" spec into a map.
// An empty spec yields a nil map (strip disabled). Whitespace around keys/values is trimmed.
func ParseStripPrefix(spec string) (map[string]string, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			return nil, fmt.Errorf("invalid --%s entry %q: expected format col=prefix", StripPrefixFlag, part)
		}
		col := strings.TrimSpace(part[:eq])
		prefix := part[eq+1:]
		if col == "" {
			return nil, fmt.Errorf("invalid --%s entry %q: column name is empty", StripPrefixFlag, part)
		}
		out[col] = prefix
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}
