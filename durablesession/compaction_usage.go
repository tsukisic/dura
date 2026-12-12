package durablesession

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/tsukisic/dura/agent"
	"github.com/tsukisic/dura/durable"
)

var compactionUsageDocument = durable.DocumentDefinition{
	Key:     "dura.conversation.compaction.usage",
	Version: 1,
	History: durable.HistorySnapshot,
}

// CompactionUsage returns committed summarization usage by configured model.
// It includes attempts that fail, retry, or produce a stale summary.
func (s *Session) CompactionUsage(ctx context.Context) (map[string]agent.Usage, error) {
	var usage map[string]agent.Usage
	err := s.rt.Transaction(ctx, func(tx *durable.Tx) error {
		var err error
		usage, err = s.readCompactionUsage(tx)
		return err
	})
	return usage, err
}

func (s *Session) readCompactionUsage(tx *durable.Tx) (map[string]agent.Usage, error) {
	usage := make(map[string]agent.Usage)
	doc, err := tx.ConversationDocument(s.conversationID(), compactionUsageDocument)
	if errors.Is(err, durable.ErrNotFound) {
		return usage, nil
	}
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(doc.Value, &usage)
	return usage, err
}

func (s *Session) recordCompactionUsage(tx *durable.Tx, model string, usage agent.Usage) error {
	if usage == (agent.Usage{}) {
		return nil
	}
	models, err := s.readCompactionUsage(tx)
	if err != nil {
		return err
	}
	total := models[model]
	addUsage(&total, usage)
	models[model] = total
	return tx.PutConversationDocument(s.conversationID(), compactionUsageDocument, models)
}

func addUsage(total *agent.Usage, usage agent.Usage) {
	total.Input += usage.Input
	total.Output += usage.Output
	total.CacheRead += usage.CacheRead
	total.CacheWrite += usage.CacheWrite
}
