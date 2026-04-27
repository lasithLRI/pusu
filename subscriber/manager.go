package subscriber

import (
	"fmt"
	"pusu/event"
	"sync"
)

type Manager struct {
	mu          sync.Mutex
	subscribers []Subscriber
	queue       *event.Queue
}

func NewManager(q *event.Queue) *Manager {
	return &Manager{queue: q}
}

func (m *Manager) Register(s Subscriber) {
	m.mu.Lock()
	m.subscribers = append(m.subscribers, s)
	m.mu.Unlock()
	fmt.Println("[SubscribersManager] Registered new subscriber")
}

func (m *Manager) Start() {
	for {
		e := m.queue.Pop()
		fmt.Printf("[SubscribersManager] Broadcasting: topic=%s\n", e.Topic)

		m.mu.Lock()
		for _, s := range m.subscribers {
			s.Receive(e)
		}
		m.mu.Unlock()
	}
}
