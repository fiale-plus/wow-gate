package adapter

import (
	"sort"
	"sync"
)

type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
}

func NewRegistry() *Registry     { return &Registry{adapters: map[string]Adapter{}} }
func DefaultRegistry() *Registry { r := NewRegistry(); r.Register(NewMockAdapter()); return r }
func (r *Registry) Register(a Adapter) {
	if a == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adapters[a.Name()] = a
}
func (r *Registry) Get(name string) (Adapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.adapters[name]
	return a, ok
}
func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := make([]string, 0, len(r.adapters))
	for k := range r.adapters {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}
func (r *Registry) All() []Adapter {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := make([]string, 0, len(r.adapters))
	for k := range r.adapters {
		n = append(n, k)
	}
	sort.Strings(n)
	a := make([]Adapter, 0, len(n))
	for _, k := range n {
		a = append(a, r.adapters[k])
	}
	return a
}
