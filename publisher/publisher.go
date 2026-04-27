package publisher

import (
	"fmt"
	"pusu/event"
	"time"
)

type Publisher interface {
	Start()
}

type SamplePublisher struct {
	name    string
	topics  []string
	manager *Manager
}

func NewSamplePublisher(name string, topics []string, m *Manager) *SamplePublisher {
	p := &SamplePublisher{
		name:    name,
		topics:  topics,
		manager: m,
	}
	m.Register(p)
	go p.Start()
	return p
}

func (p *SamplePublisher) Start() {
	for i := 0; ; i++ {
		topic := p.topics[i%len(p.topics)]
		e := event.Event{
			Topic: topic,
			Payload: map[string]any{
				"source":  p.name,
				"message": fmt.Sprintf("event #%d from %s", i+1, p.name),
			},
		}
		fmt.Printf("[Publisher:%s] Emitting: topic=%s, %s\n", p.name, topic, e.Payload["message"])
		p.manager.Submit(e)
		time.Sleep(2 * time.Second)
	}
}
