package main

import (
	"net/url"
	"strings"

	"github.com/bytedance/sonic"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &GitMessage{}

type GitMessage struct {
	changes       []map[string]interface{}
	repositoryID  string
	repositoryURL string
	commitHash    string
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
	metadata := make(map[string]string, 3)
	if m.repositoryID != "" {
		metadata["git.repository"] = m.repositoryID
	}
	if m.commitHash != "" {
		metadata["git.commit"] = m.commitHash
	}
	if repositoryURL := sanitizedRepositoryURL(m.repositoryURL); repositoryURL != "" {
		metadata["git.url"] = repositoryURL
	}
	return metadata, nil
}

func sanitizedRepositoryURL(value string) string {
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil || (parsed.Scheme != gitSchemeHTTPS && parsed.Scheme != gitSchemeHTTP && parsed.Scheme != gitSchemeSSH) || parsed.Host == "" || parsed.RawQuery != "" || parsed.Fragment != "" {
		return ""
	}
	if parsed.User != nil {
		if parsed.Scheme == gitSchemeSSH {
			parsed.User = url.User(parsed.User.Username())
		} else {
			parsed.User = nil
		}
	}
	return parsed.String()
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
