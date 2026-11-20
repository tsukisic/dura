package pisession_test

import (
	"bytes"
	"reflect"
	"testing"
	"time"

	"github.com/tsukisic/gopi/pisession"
	"github.com/tsukisic/gopi/session"
)

func TestBashExecutionRoundTrip(t *testing.T) {
	code := 7
	want := session.BashRecord{Command: "exit 7", ExcludeFromContext: true, BashResult: session.BashResult{Output: "partial", ExitCode: &code, Truncated: true, FullOutputPath: "log"}}
	msg := want.Message()
	stamp := time.Now()
	a := pisession.Archive{ID: "shell", CWD: "/", Timestamp: stamp, Entries: []session.Entry{{ID: "cmd", Time: stamp, Type: session.EntryMessage, Message: &msg}}}
	var buf bytes.Buffer
	if err := pisession.Encode(&buf, a); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buf.Bytes(), []byte(`"role":"bashExecution"`)) || bytes.Contains(buf.Bytes(), []byte("bash_execution")) {
		t.Fatalf("unexpected Pi message: %s", buf.Bytes())
	}
	back, err := pisession.Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := session.DecodeBash(*back.Entries[0].Message)
	if !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("bash record = %+v", got)
	}
}
