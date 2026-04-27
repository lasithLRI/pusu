package publisher

import (
	"fmt"
	"pusu/event"
	"sync"
)

type Manager struct {
	mu         sync.Mutex
	publishers []Publisher

	bufMu   sync.Mutex
	bufCond *sync.Cond
	buffer  []event.Event

	queue *event.Queue
}

func NewManager(q *event.Queue) *Manager {
	m := &Manager{queue: q}
	m.bufCond = sync.NewCond(&m.bufMu)
	return m
}

func (m *Manager) Register(p Publisher) {
	m.mu.Lock()
	m.publishers = append(m.publishers, p)
	m.mu.Unlock()
	fmt.Println("[PublishersManager] Registered new publisher")
}

func (m *Manager) Submit(e event.Event) {
	m.bufMu.Lock()
	m.buffer = append(m.buffer, e)
	m.bufMu.Unlock()
	m.bufCond.Signal()
}

func (m *Manager) Start() {
	for {
		m.bufMu.Lock()
		for len(m.buffer) == 0 {
			m.bufCond.Wait()
		}
		e := m.buffer[0]
		m.buffer = m.buffer[1:]
		m.bufMu.Unlock()

		fmt.Printf("[PublishersManager] Forwarding to EventQueue: topic=%s\n", e.Topic)
		m.queue.Push(e)
	}
}
