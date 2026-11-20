package durable_test

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/tsukisic/gopi/durable"
)

func ExampleNewDocumentDraft() {
	type label struct {
		Name string `json:"name"`
	}
	type note struct {
		Title  string  `json:"title"`
		Labels []label `json:"labels"`
	}

	check := func(err error) {
		if err != nil {
			panic(err)
		}
	}
	ctx := context.Background()
	r, err := durable.OpenMemory()
	check(err)
	defer r.Close()
	def := durable.DocumentDefinition{Key: "note", Version: 1}
	check(r.Transaction(ctx, func(tx *durable.Tx) error {
		return tx.PutDocument(def, note{Title: "Draft", Labels: []label{{Name: "writing"}}})
	}))

	base, err := r.Snapshot(ctx, def)
	check(err)
	rename, err := durable.NewDocumentDraft(def, base)
	check(err)
	tag, err := durable.NewDocumentDraft(def, base)
	check(err)

	var local note
	check(rename.Decode(&local))
	check(rename.Set(durable.DocumentPath{"title"}, local.Title+" for review"))
	check(tag.Splice(durable.DocumentPath{"labels"}, 1, 0, label{Name: "review"}))
	renamePatch, err := rename.Prepare()
	check(err)
	tagPatch, err := tag.Prepare()
	check(err)

	_, err = r.ApplyDocumentPatch(ctx, renamePatch)
	check(err)
	// Use this same Tx method in TaskContext.Commit alongside a transition.
	check(r.Transaction(ctx, func(tx *durable.Tx) error {
		saved, err := tx.ApplyDocumentPatch(tagPatch)
		if err != nil {
			return err
		}
		return json.Unmarshal(saved.Value, &local)
	}))
	fmt.Println(local.Title, local.Labels[1].Name)
	// Output: Draft for review review
}
