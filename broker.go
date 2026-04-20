package main

import (
	"sync"
)

// Message is the unit stored in the broker. Using any supports multiple payload
// types (strings, structs, etc.) while keeping the API simple for strings.
type Message any

// Broker is an in-memory message log. All published messages are retained so
// that subscribers who join later can still read the full history from the
// beginning, each at their own pace.
type Broker struct {
	mu       sync.RWMutex
	messages []Message
}

// NewBroker creates an empty broker.
func NewBroker() *Broker {
	return &Broker{
		messages: make([]Message, 0),
	}
}

// appendMessage adds a message to the end of the log. Called by Publisher.
func (b *Broker) appendMessage(m Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.messages = append(b.messages, m)
}

// messageAt returns the message at index i if it exists. Caller must hold
// no locks; this takes a read lock briefly.
func (b *Broker) messageAt(i int) (Message, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if i < 0 || i >= len(b.messages) {
		return nil, false
	}
	return b.messages[i], true
}
