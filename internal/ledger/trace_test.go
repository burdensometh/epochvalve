package ledger

import "testing"

func strptr(value string) *string { return &value }

func TestTraceStateFlagsContentConflict(t *testing.T) {
	cases := []struct {
		name  string
		trace TransportTrace
		want  string
	}{
		{
			name: "same key and receipt with corrupt target content",
			trace: TransportTrace{
				Reference:       Reference{Commit: 7, EventID: "ev1_a"},
				AuthorityDigest: "authority-digest",
				TargetEventID:   strptr("ev1_a"),
				TargetDigest:    strptr("corrupt-digest"),
				ReceiptEventID:  strptr("ev1_a"),
			},
			want: "projection_content_conflict",
		},
		{
			name: "identity conflict wins over content conflict",
			trace: TransportTrace{
				Reference:       Reference{Commit: 7, EventID: "ev1_a"},
				AuthorityDigest: "authority-digest",
				TargetEventID:   strptr("ev1_other"),
				TargetDigest:    strptr("corrupt-digest"),
				ReceiptEventID:  strptr("ev1_a"),
			},
			want: "projection_identity_conflict",
		},
		{
			name: "receipt identity conflict wins",
			trace: TransportTrace{
				Reference:       Reference{Commit: 7, EventID: "ev1_a"},
				AuthorityDigest: "authority-digest",
				TargetEventID:   strptr("ev1_a"),
				TargetDigest:    strptr("authority-digest"),
				ReceiptEventID:  strptr("ev1_other"),
			},
			want: "receipt_identity_conflict",
		},
		{
			name: "matching content is projected",
			trace: TransportTrace{
				Reference:       Reference{Commit: 7, EventID: "ev1_a"},
				AuthorityDigest: "same-digest",
				TargetEventID:   strptr("ev1_a"),
				TargetDigest:    strptr("same-digest"),
				ReceiptEventID:  strptr("ev1_a"),
			},
			want: "projected",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := traceState(tc.trace); got != tc.want {
				t.Fatalf("traceState() = %q, want %q", got, tc.want)
			}
		})
	}
}
