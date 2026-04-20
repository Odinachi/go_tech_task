package main

import "fmt"

// Demo follows the assessment sequence:
// - broker + publisher, first 5 publishes
// - subscriber1 subscribes, second 5 publishes
// - subscriber2 subscribes
// Each subscriber should observe 10 messages (5 + 5), 20 log lines total.
func main() {
	broker := NewBroker()
	publisher := NewPublisher(broker)

	for i := 1; i <= 5; i++ {
		publisher.Publish(fmt.Sprintf("msg-%d", i))
	}

	sub1 := NewSubscriber(broker, "Subscriber1")
	sub1.Subscribe()
	// Second subscribe must no-op per spec.
	sub1.Subscribe()

	for i := 6; i <= 10; i++ {
		publisher.Publish(fmt.Sprintf("msg-%d", i))
	}

	sub2 := NewSubscriber(broker, "Subscriber2")
	sub2.Subscribe()
	sub2.Subscribe()

	// Both start from index 0, so each drains 10 messages in order.
	fmt.Println("--- Subscriber1 (expect 10 lines) ---")
	n1 := sub1.DrainAll()
	fmt.Println("--- Subscriber2 (expect 10 lines) ---")
	n2 := sub2.DrainAll()

	fmt.Printf("\nTotals: sub1=%d sub2=%d (expected 10 each, 20 logs)\n", n1, n2)
}
