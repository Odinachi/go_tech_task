package main

// Publisher sends messages into a Broker. Multiple Publish calls are allowed;
// order is preserved in the broker's log.
type Publisher struct {
	broker *Broker
}

// NewPublisher binds a publisher to a broker.
func NewPublisher(b *Broker) *Publisher {
	return &Publisher{broker: b}
}

// Publish appends one message to the broker. Safe for concurrent use with
// other publishers and subscribers.
func (p *Publisher) Publish(m Message) {
	if p == nil || p.broker == nil {
		return
	}
	p.broker.appendMessage(m)
}
