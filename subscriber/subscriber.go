package subscriber

import (
	"fmt"
	"pusu/event"
	"sync"
)

type Subscriber interface {
	Receive(e event.Event)
	Start()
}

type SimpleSubscriber struct {
	name  string
	topic string
	mu    sync.Mutex
	cond  *sync.Cond
	queue []event.Event
}

func NewSimpleSubscriber(name, topic string, m *Manager) *SimpleSubscriber {
	s := &SimpleSubscriber{
		name:  name,
		topic: topic,
	}
	s.cond = sync.NewCond(&s.mu)
	m.Register(s)
	go s.Start()
	return s
}

func (s *SimpleSubscriber) Receive(e event.Event) {
	if e.Topic != s.topic {
		return
	}
	s.mu.Lock()
	s.queue = append(s.queue, e)
	s.mu.Unlock()
	s.cond.Signal()
}

func (s *SimpleSubscriber) Start() {
	fmt.Printf("[Subscriber:%s] Listening for topic=%s\n", s.name, s.topic)
	for {
		s.mu.Lock()
		for len(s.queue) == 0 {
			s.cond.Wait()
		}
		e := s.queue[0]
		s.queue = s.queue[1:]
		s.mu.Unlock()

		fmt.Printf("[Subscriber:%s] Processing: topic=%s, payload=%v\n", s.name, e.Topic, e.Payload)
	}
}
