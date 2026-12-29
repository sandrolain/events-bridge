package main

import (
	coapmessage "github.com/plgd-dev/go-coap/v3/message"
	"github.com/sandrolain/events-bridge/src/common"
	"github.com/sandrolain/events-bridge/src/message"
)

var _ message.SourceMessage = &CoAPMessage{}

// CoAPMessage holds a copy of the request: go-coap recycles the original when the handler
// returns, and the pipeline can still use the message after the request timed out.
type CoAPMessage struct {
	id       []byte
	metadata map[string]string
	data     []byte
	done     chan message.ResponseStatus
	reply    chan *message.Reply
}

func (m *CoAPMessage) GetID() []byte {
	return m.id
}

func (m *CoAPMessage) GetMetadata() (map[string]string, error) {
	return common.CopyMap(m.metadata, nil), nil
}

func (m *CoAPMessage) GetData() ([]byte, error) {
	return m.data, nil
}

func metadataFromOptions(options coapmessage.Options) map[string]string {
	res := make(map[string]string, len(options))
	for _, opt := range options {
		key := opt.ID.String()
		var val string
		if opt.ID == coapmessage.ContentFormat && len(opt.Value) == 1 {
			b := opt.Value[0]
			val = coapmessage.MediaType(b).String()
		} else {
			val = string(opt.Value)
		}
		res[key] = val
	}
	return res
}

func (m *CoAPMessage) Ack(data *message.Reply) error {
	if data != nil {
		message.SendReply(m.reply, data)
	} else {
		message.SendResponseStatus(m.done, message.ResponseStatusAck)
	}
	return nil
}

func (m *CoAPMessage) Nak() error {
	message.SendResponseStatus(m.done, message.ResponseStatusNak)
	return nil
}
