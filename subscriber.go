package main

import (
	"fmt"
	"sync"
)

// Subscriber reads from a Broker starting at offset 0 on the first successful
// Subscribe. Each subscriber has its own offset so multiple subscribers can
// each consume the same logical stream independently and in order.
type Subscriber struct {
	broker *Broker
	name   string

	mu sync.Mutex
	// offset is the next index to deliver; incremented after each successful read.
	offset int
	// subscribeOnce ensures Subscribe is a no-op after the first call.
	subscribeOnce sync.Once
	subscribed    bool
}

// NewSubscriber creates a subscriber; Subscribe must be called before reads.
func NewSubscriber(b *Broker, name string) *Subscriber {
	return &Subscriber{broker: b, name: name}
}

// Subscribe activates the subscriber. Per requirements, calling Subscribe
// more than once has no effect (the first call wins; offset is not reset).
func (s *Subscriber) Subscribe() {
	if s == nil || s.broker == nil {
		return
	}
	s.subscribeOnce.Do(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.subscribed = true
		// Start from the beginning of the retained log so late joiners still
		// see all messages published before and after they subscribed.
		s.offset = 0
	})
}

// Next returns the next message for this subscriber in publication order.
// ok is false when there is no message yet at this subscriber's position
// (caller can retry). Messages are never returned twice for the same subscriber.
func (s *Subscriber) Next() (Message, bool) {
	if s == nil || s.broker == nil {
		return nil, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.subscribed {
		return nil, false
	}
	msg, ok := s.broker.messageAt(s.offset)
	if !ok {
		return nil, false
	}
	s.offset++
	return msg, true
}

// DrainAll reads every available message from the current offset until caught
// up, printing each one. Used by the demo; production code might use channels
// or blocking waits instead.
func (s *Subscriber) DrainAll() int {
	n := 0
	for {
		msg, ok := s.Next()
		if !ok {
			break
		}
		n++
		fmt.Printf("[%s] #%d: %v\n", s.name, n, msg)
	}
	return n
}
