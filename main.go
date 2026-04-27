package main

import (
	"fmt"
	"pusu/event"
	"pusu/publisher"
	"pusu/subscriber"
	"time"
)

func main() {
	fmt.Println("=== PuSu: Publisher-Subscriber Demo ===")
	fmt.Println()

	queue := event.NewQueue()
	go queue.Start()

	pubManager := publisher.NewManager(queue)
	subManager := subscriber.NewManager(queue)

	go pubManager.Start()
	go subManager.Start()

	subscriber.NewSimpleSubscriber("alice", "news", subManager)
	subscriber.NewSimpleSubscriber("bob", "sports", subManager)

	publisher.NewSamplePublisher("news-bot", []string{"news", "sports"}, pubManager)

	fmt.Println("System running for 10 seconds...")
	fmt.Println()

	time.Sleep(10 * time.Second)

	fmt.Println()
	fmt.Println("=== Demo complete ===")
}
