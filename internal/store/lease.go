package store

import "sync"

type LeasePool struct {
	mu      sync.Mutex
	inUse   int
	limit   int
	release int
}

func NewLeasePool(limit int) *LeasePool { return &LeasePool{limit: limit} }

func (p *LeasePool) Acquire() (func(), bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.inUse >= p.limit {
		return nil, false
	}
	p.inUse++
	once := sync.Once{}
	return func() {
		once.Do(func() {
			p.mu.Lock()
			if p.inUse < p.limit {
				p.inUse--
				p.release++
			}
			p.mu.Unlock()
		})
	}, true
}

func (p *LeasePool) Stats() (inUse, released int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.inUse, p.release
}
