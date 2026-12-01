package main

import (
	"github.com/bytedance/sonic"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &GitMessage{}

type GitMessage struct {
	changes      []map[string]interface{}
	repositoryID string
	commitHash   string
}

func (m *GitMessage) GetID() []byte {
	if len(m.changes) > 0 {
		if commitHash, ok := m.changes[0]["commit"].(string); ok {
			return []byte(commitHash)
		}
	}
	return nil
}

func (m *GitMessage) GetMetadata() (map[string]string, error) {
	metadata := make(map[string]string, 2)
	if m.repositoryID != "" {
		metadata["git.repository"] = m.repositoryID
	}
	if m.commitHash != "" {
		metadata["git.commit"] = m.commitHash
	}
	return metadata, nil
}

func (m *GitMessage) GetData() ([]byte, error) {
	b, err := sonic.Marshal(m.changes)
	if err != nil {
		return nil, err
	}
	return b, nil
}

func (m *GitMessage) Ack(data *message.ReplyData) error {
	// Git source doesn't support reply
	return nil
}

func (m *GitMessage) Nak() error {
	return nil
}
