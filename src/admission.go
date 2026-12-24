package main

import (
	"context"
	"sync"
	"time"
)

type permits struct {
	executing chan struct{}
	waiting   chan struct{}
	mu        sync.Mutex
	rooms     map[string]*room
	keyLimit  int
}

type room struct {
	slots chan struct{}
	refs  int
}

func newPermits() *permits {
	return &permits{executing: make(chan struct{}, max(1, number("RESERVE_WORKERS", 32))),
		waiting: make(chan struct{}, max(1, number("WAITING_ROOM_SIZE", 256))),
		rooms:   make(map[string]*room), keyLimit: max(1, number("PER_PRODUCT_WORKERS", 4))}
}

// Both queue time and queue size are bounded. Per-product waiters don't hold global execution slots.
func (p *permits) enter(ctx context.Context, key string) (func(), bool) {
	select {
	case p.waiting <- struct{}{}:
	default:
		return nil, false
	}
	defer func() { <-p.waiting }()
	p.mu.Lock()
	r := p.rooms[key]
	if r == nil {
		r = &room{slots: make(chan struct{}, p.keyLimit)}
		p.rooms[key] = r
	}
	r.refs++
	p.mu.Unlock()
	forget := func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		r.refs--
		if r.refs == 0 {
			delete(p.rooms, key)
		}
	}
	wait, cancel := context.WithTimeout(ctx, time.Duration(max(1, number("WAITING_ROOM_WAIT_MS", 75)))*time.Millisecond)
	defer cancel()
	select {
	case r.slots <- struct{}{}:
	case <-wait.Done():
		forget()
		return nil, false
	}
	select {
	case p.executing <- struct{}{}:
		return func() { <-p.executing; <-r.slots; forget() }, true
	case <-wait.Done():
		<-r.slots
		forget()
		return nil, false
	}
}

type rateWindow struct {
	mu     sync.Mutex
	second int64
	users  map[string]int
	limit  int
}

func (l *rateWindow) allow(user string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now().Unix()
	if now != l.second {
		l.second = now
		l.users = make(map[string]int)
	}
	if l.users[user] >= l.limit {
		return false
	}
	if _, ok := l.users[user]; !ok && len(l.users) >= 100000 {
		return false
	}
	l.users[user]++
	return true
}
