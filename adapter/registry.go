package adapter

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/abcdlsj/ryn"
)

// Registry manages registered provider AdapterFactory implementations,
// capability lookups, sessionless probing, and Open dispatch.
type Registry struct {
	mu       sync.RWMutex
	adapters map[ryn.Provider]ryn.AdapterFactory
	syncRoot bool
}

// NewRegistry creates an isolated adapter Registry (useful for tests or custom wiring).
func NewRegistry() *Registry {
	return &Registry{
		adapters: make(map[ryn.Provider]ryn.AdapterFactory),
	}
}

var defaultRegistry = &Registry{
	adapters: make(map[ryn.Provider]ryn.AdapterFactory),
	syncRoot: true,
}

// Default returns the package-level Registry that stays synchronized with root ryn.
func Default() *Registry {
	return defaultRegistry
}

// Register registers factory in r. When r is the Default registry, it delegates
// directly to root ryn so there is a single source of truth.
func (r *Registry) Register(factory ryn.AdapterFactory) error {
	if r.syncRoot {
		return ryn.RegisterAdapter(factory)
	}
	if factory == nil {
		return ryn.NewError(ryn.ErrInvalidConfig, "", "register_adapter", "adapter factory must not be nil")
	}
	p := factory.Provider()
	if !p.Valid() {
		return ryn.NewError(ryn.ErrInvalidConfig, "", "register_adapter", "adapter provider must not be empty")
	}
	r.mu.Lock()
	r.adapters[p] = factory
	r.mu.Unlock()
	return nil
}

// MustRegister registers factory and panics if registration fails.
func (r *Registry) MustRegister(factory ryn.AdapterFactory) {
	if err := r.Register(factory); err != nil {
		panic(err)
	}
}

// Unregister removes the adapter for provider from r.
func (r *Registry) Unregister(provider ryn.Provider) {
	if r.syncRoot {
		ryn.UnregisterAdapter(provider)
		return
	}
	r.mu.Lock()
	delete(r.adapters, provider)
	r.mu.Unlock()
}

// Lookup returns the AdapterFactory registered for provider, if any.
func (r *Registry) Lookup(provider ryn.Provider) (ryn.AdapterFactory, bool) {
	if r.syncRoot {
		return ryn.LookupAdapter(provider)
	}
	r.mu.RLock()
	factory, ok := r.adapters[provider]
	r.mu.RUnlock()
	return factory, ok
}

// Capabilities returns the declared Capabilities for provider, if registered.
func (r *Registry) Capabilities(provider ryn.Provider) (ryn.Capabilities, bool) {
	factory, ok := r.Lookup(provider)
	if !ok {
		return ryn.Capabilities{}, false
	}
	return factory.Capabilities(), true
}

// Providers returns all registered providers in sorted order.
func (r *Registry) Providers() []ryn.Provider {
	if r.syncRoot {
		return ryn.RegisteredProviders()
	}
	r.mu.RLock()
	out := make([]ryn.Provider, 0, len(r.adapters))
	for p := range r.adapters {
		out = append(out, p)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// Probe performs sessionless discovery for provider via r.
func (r *Registry) Probe(ctx context.Context, provider ryn.Provider, commandPrefix ...string) ryn.ProbeResult {
	factory, ok := r.Lookup(provider)
	if !ok {
		return ryn.ProbeResult{
			Provider:  provider,
			Installed: false,
			Error:     fmt.Sprintf("no adapter registered for provider %q", provider),
		}
	}
	return factory.Probe(ctx, commandPrefix...)
}

// ProbeAll probes all built-in providers plus any extra providers registered in r.
func (r *Registry) ProbeAll(ctx context.Context) []ryn.ProbeResult {
	seen := make(map[ryn.Provider]struct{})
	order := make([]ryn.Provider, 0, len(ryn.KnownProviders()))
	for _, p := range ryn.KnownProviders() {
		seen[p] = struct{}{}
		order = append(order, p)
	}
	for _, p := range r.Providers() {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			order = append(order, p)
		}
	}

	results := make([]ryn.ProbeResult, 0, len(order))
	for _, p := range order {
		results = append(results, r.Probe(ctx, p))
	}
	return results
}

// Open validates cfg, enforces refuse-on-open capability checks, and opens a Session.
func (r *Registry) Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	if err := ryn.ValidateConfig(cfg); err != nil {
		return nil, err
	}
	factory, ok := r.Lookup(cfg.Provider)
	if !ok {
		return nil, ryn.NewError(ryn.ErrInvalidConfig, cfg.Provider, "open", fmt.Sprintf("no adapter registered for provider %q", cfg.Provider))
	}
	if err := ryn.ValidateCapabilities(cfg, factory.Capabilities()); err != nil {
		return nil, err
	}
	return factory.Open(ctx, cfg)
}

// Package-level helpers operating on Default().

func Register(factory ryn.AdapterFactory) error { return defaultRegistry.Register(factory) }
func MustRegister(factory ryn.AdapterFactory)   { defaultRegistry.MustRegister(factory) }
func Unregister(provider ryn.Provider)          { defaultRegistry.Unregister(provider) }
func Lookup(provider ryn.Provider) (ryn.AdapterFactory, bool) {
	return defaultRegistry.Lookup(provider)
}
func Capabilities(provider ryn.Provider) (ryn.Capabilities, bool) {
	return defaultRegistry.Capabilities(provider)
}
func Providers() []ryn.Provider { return defaultRegistry.Providers() }
func Probe(ctx context.Context, provider ryn.Provider, commandPrefix ...string) ryn.ProbeResult {
	return defaultRegistry.Probe(ctx, provider, commandPrefix...)
}
func ProbeAll(ctx context.Context) []ryn.ProbeResult { return defaultRegistry.ProbeAll(ctx) }
func Open(ctx context.Context, cfg ryn.Config) (ryn.Session, error) {
	return defaultRegistry.Open(ctx, cfg)
}
