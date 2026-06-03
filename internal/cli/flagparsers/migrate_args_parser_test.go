package flagparsers

import "testing"

func TestParseColumnRenames(t *testing.T) {
	testCases := []struct {
		desc      string
		input     string
		expected  map[string]string
		expectErr bool
	}{
		{desc: "empty input yields nil map", input: "", expected: nil},
		{desc: "whitespace only yields nil map", input: "   ", expected: nil},
		{
			desc:     "single mapping",
			input:    "time:created_at",
			expected: map[string]string{"time": "created_at"},
		},
		{
			desc:     "multiple mappings with spaces",
			input:    " time:created_at , symbol:product_symbol ",
			expected: map[string]string{"time": "created_at", "symbol": "product_symbol"},
		},
		{desc: "missing colon is an error", input: "time-created_at", expectErr: true},
		{desc: "empty source is an error", input: ":created_at", expectErr: true},
		{desc: "empty destination is an error", input: "time:", expectErr: true},
		{desc: "duplicate source is an error", input: "time:a,time:b", expectErr: true},
	}

	for _, tc := range testCases {
		got, err := parseColumnRenames(tc.input)
		if tc.expectErr {
			if err == nil {
				t.Errorf("test: %s\nexpected error, none received", tc.desc)
			}
			continue
		}
		if err != nil {
			t.Errorf("test: %s\nunexpected error: %v", tc.desc, err)
			continue
		}
		if len(got) != len(tc.expected) {
			t.Errorf("test: %s\nexpected %d entries, got %d", tc.desc, len(tc.expected), len(got))
			continue
		}
		for k, v := range tc.expected {
			if got[k] != v {
				t.Errorf("test: %s\nexpected %s->%s, got %s->%s", tc.desc, k, v, k, got[k])
			}
		}
	}
}
