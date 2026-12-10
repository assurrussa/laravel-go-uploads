package mediaresizer //nolint:testpackage // Exercises the internal Outbox payload matcher directly.

import "testing"

func TestJobStatusMatchesOnlyValidPayloadFileIDs(t *testing.T) {
	for _, tt := range []struct {
		name, payload string
		match         bool
	}{
		{"numeric", `{"fileId":42,"other":true}`, true},
		{"string", `{"fileId":"42"}`, true},
		{"escaped field and value", `{"file\u0049d":"4\u0032"}`, true},
		{"malformed with matching text", `{"fileId":42}broken`, false},
		{"malformed before key", `{"other":   ,"fileId":42}`, false},
		{"unrelated file", `{"fileId":41}`, false},
		{"prefix match", `{"fileId":420}`, false},
		{"nested file", `{"meta":{"fileId":42}}`, false},
		{"not an object", `[{"fileId":42}]`, false},
		{"null", `{"fileId":null}`, false},
		{"non-canonical field", `{"FileId":42}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if match := payloadHasFileID(tt.payload, "42"); match != tt.match {
				t.Fatalf("payload match = %t, want %t", match, tt.match)
			}
		})
	}
}
