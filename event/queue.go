package event

import (
	"fmt"
	"sync"
)

type Queue struct {
	// Only touched by the Start() goroutine
	events []Event

	// Push side: producers deposit events here
	inMu   sync.Mutex
	inCond *sync.Cond
	inbox  []Event

	// Pop side: consumers take events from here
	outMu   sync.Mutex
	outCond *sync.Cond
	outbox  []Event
}

func NewQueue() *Queue {
	q := &Queue{}
	q.inCond = sync.NewCond(&q.inMu)
	q.outCond = sync.NewCond(&q.outMu)
	return q
}

func (q *Queue) Push(e Event) {
	q.inMu.Lock()
	q.inbox = append(q.inbox, e)
	q.inMu.Unlock()
	q.inCond.Signal()
}

func (q *Queue) Pop() Event {
	q.outMu.Lock()
	for len(q.outbox) == 0 {
		q.outCond.Wait()
	}
	e := q.outbox[0]
	q.outbox = q.outbox[1:]
	q.outMu.Unlock()
	return e
}

func (q *Queue) Start() {
	for {
		q.inMu.Lock()
		for len(q.inbox) == 0 {
			q.inCond.Wait()
		}
		q.events = append(q.events, q.inbox...)
		q.inbox = q.inbox[:0]
		q.inMu.Unlock()

		fmt.Printf("[EventQueue] Processing %d event(s)\n", len(q.events))

		q.outMu.Lock()
		q.outbox = append(q.outbox, q.events...)
		q.events = q.events[:0]
		q.outMu.Unlock()
		q.outCond.Broadcast()
	}
}
