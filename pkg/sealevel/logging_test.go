package sealevel

import (
	"slices"
	"strings"
	"testing"
)

func TestBoundedLogRecorderByteLimit(t *testing.T) {
	nearLimit := strings.Repeat("x", maxRecordedLogBytes-2)
	unicodeNearLimit := strings.Repeat("é", (maxRecordedLogBytes-2)/2)
	for _, test := range []struct {
		name string
		logs []string
		want []string
	}{
		{name: "no messages"},
		{name: "empty message", logs: []string{""}, want: []string{""}},
		{name: "below limit", logs: []string{nearLimit + "x"}, want: []string{nearLimit + "x"}},
		{name: "exact limit", logs: []string{nearLimit + "xx"}, want: []string{"Log truncated"}},
		{name: "above limit then small", logs: []string{nearLimit + "xxx", "small"}, want: []string{"Log truncated", "small"}},
		{name: "exact remainder then smaller", logs: []string{nearLimit, "xx", "x", "x"}, want: []string{nearLimit, "Log truncated", "x"}},
		{name: "UTF-8 byte length", logs: []string{unicodeNearLimit, "é", "x"}, want: []string{unicodeNearLimit, "Log truncated", "x"}},
		{name: "marker text is content", logs: []string{"Log truncated", nearLimit, nearLimit}, want: []string{"Log truncated", "Log truncated"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := NewBoundedLogRecorder()
			for _, log := range test.logs {
				r.Log(log)
			}
			if !slices.Equal(r.Logs, test.want) {
				t.Fatalf("unexpected retained messages: got %d entries, want %d", len(r.Logs), len(test.want))
			}
			contentBytes := 0
			for _, log := range r.Logs {
				contentBytes += len(log)
			}
			if r.truncated {
				contentBytes -= len("Log truncated")
			}
			if contentBytes >= maxRecordedLogBytes || contentBytes != r.bytesWritten {
				t.Fatalf("retained %d content bytes, accounted %d", contentBytes, r.bytesWritten)
			}
		})
	}
}
