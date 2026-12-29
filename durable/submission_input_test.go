package durable

import "testing"

func TestSubmissionInputIdentity(t *testing.T) {
	t.Parallel()
	original := []byte(`{"id":9007199254740992,"items":[1,2]}`)
	for _, tc := range []struct {
		input string
		match bool
	}{
		{`{"items":[1,2],"id":9007199254740992}`, true},
		{`{"items":[1,2],"id":9007199254740993}`, false},
		{`{"items":[2,1],"id":9007199254740992}`, false},
	} {
		if sameSubmissionInput([]byte(tc.input), original) != tc.match {
			t.Errorf("unexpected identity for %s", tc.input)
		}
	}
}
