package pidurable

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestChordReplay(t *testing.T) {
	root, err := decodeChordJSON([]byte(`{"text":"😀abc","list":[{"x":1},2,3],"obsolete":true}`))
	if err != nil {
		t.Fatal(err)
	}
	ops := `[
		["t",["text"],2],["a",["text"],"!"],["s",["list",0,"x"],4],
		["p",["list"],1,1,["new","extra"]],["m",["list"],[3,1,0,2]],
		["d",["list",3]],["d",["obsolete"]],["s",["list",3],null],
		["s",[5],true],["p",["list"],99,99,["last"]]
	]`
	value, err := applyChordOps(root, []byte(ops))
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), `{"5":true,"list":[3,"new",{"x":4},null,"last"],"text":"abc!"}`; got != want {
		t.Fatalf("value = %s, want %s", got, want)
	}

	value, err = applyChordOps(value, []byte(`[["r",[1,2]],["p",[],0,1,[3]],["m",[],[1,0]],["r",{"text":"\uD83D\uDE00"}]]`))
	if err != nil {
		t.Fatal(err)
	}
	data, err = json.Marshal(value)
	if err != nil || string(data) != `{"text":"😀"}` {
		t.Fatalf("replace value = %s, err = %v", data, err)
	}
}

func TestChordRejectsMalformedAndUnsupportedOperations(t *testing.T) {
	for _, tc := range []struct {
		delta string
		want  string
	}{
		{`null`, "must be an array"},
		{`[["#",1,["a"]]]`, "unsupported operation"},
		{`[["s",1,"compressed path"]]`, "requires an inline path"},
		{`[["s",["constructor","prototype"],{}]]`, "unsafe path"},
		{`[["a",["list"],"suffix"]]`, "expected a string target"},
		{`[["a",["text"],3]]`, "expected a string suffix"},
		{`[["t",["text"],1]]`, "lone UTF-16 surrogate"},
		{`[["s",["text"],"\uD800"]]`, "lone UTF-16 surrogate"},
		{`[["s",["list",4],1]]`, "invalid array index"},
		{`[["s",["list","0"],1]]`, "invalid array index"},
		{`[["s",["missing","x"],1]]`, "unresolvable path"},
		{`[["p",["list"],1,0,{}]]`, "splice items must be an array"},
		{`[["m",["list"],[0,0]]]`, "permutation must be a bijection"},
	} {
		t.Run(tc.want+"/"+tc.delta, func(t *testing.T) {
			root, err := decodeChordJSON([]byte(`{"list":[1,2],"text":"😀x"}`))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := applyChordOps(root, []byte(tc.delta)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}
