// Package stateless is the stateless engine kind (RFC §30–31): the
// transactions are the database's. Every instance runs commands with a
// kernel over the main store, which keeps the state, the timers and the
// outbox; leases in the store share the work between the instances. A binary gets it by linking this package
// (reasonrd does); `engine: stateless` in engine.yaml, the default.
//
// The kind adds two roles to the host's: timers runs the fired timers of
// the main store, dispatch runs its effect stream (asynchronous
// projections, the event store, the forget log, the ACL reactions of other
// bounded contexts, the external requests).
package stateless

import (
	"context"
	"errors"
	"time"

	"github.com/tycheg/reasonr-engine/kind"
	"github.com/tycheg/reasonr-engine/port"
)

func init() { kind.RegisterKind("stateless", Kind{}) }

// Kind is the stateless engine kind.
type Kind struct{}

var (
	_ kind.Kind          = Kind{}
	_ kind.KindTestRoles = Kind{}
)

// TimerInterval is how often the timers role looks for fired timers.
const TimerInterval = time.Second

// timerBatch is how many fired timers one lease takes.
const timerBatch = 100

// Open opens the engine on the host: the executor is a kernel over the main
// store (the host's configuration); the effect stream of the main store is
// built here.
func (Kind) Open(_ context.Context, h kind.Host) (kind.Engine, error) {
	k, err := h.NewKernel(h.KernelConfig())
	if err != nil {
		return nil, err
	}
	e := &engine{h: h, k: k, interval: TimerInterval}
	src, ok := h.State().(kind.EffectSource)
	if !ok {
		return e, nil // a main store without an outbox: no effect stream
	}
	cfg := h.Config()
	var consumers []kind.Consumer
	if cfg.Contexts != nil {
		// A process of some bounded contexts: events of other bounded
		// contexts go to the ACL reactions of its own (RFC §23.2).
		consumers = append(consumers, h.ACL(cfg.Contexts, h.Programs(), k.Deliver))
	}
	queue, _ := h.State().(kind.RequestQueue)
	effects, err := h.Effects(kind.EffectsConfig{Source: src, Catalog: h.Programs(), Consumers: consumers, Requests: queue, Logger: h.Log()})
	if err != nil {
		return nil, err
	}
	if effects.Wake != nil {
		h.OnRequests(effects.Wake)
	}
	e.effects = effects
	return e, nil
}

// TestRoles: the tests run the timers and the effect stream next to the engine.
func (Kind) TestRoles() []string { return []string{"timers", "dispatch"} }

type engine struct {
	h        kind.Host
	k        kind.Kernel
	effects  *kind.Effects
	interval time.Duration
}

func (e *engine) Executor() kind.Executor { return e.k }
func (e *engine) Close() error            { return nil }

func (e *engine) Roles() []kind.Role {
	roles := []kind.Role{{Name: "timers", Run: e.runTimers}}
	if e.effects != nil {
		roles = append(roles, kind.Role{Name: "dispatch", Run: e.effects.Run(e.h.Coordinator())})
	}
	return roles
}

// runTimers is the timers role: every interval it leases the fired timers
// and runs their commands.
func (e *engine) runTimers(ctx context.Context) error {
	if e.h.Timers() == nil {
		return errors.New("the timers role: the main store cannot keep timers")
	}
	tick := time.NewTicker(e.interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			e.fireDue(ctx)
		}
	}
}

// fireDue runs every timer that has fired by now, of the tenants the host
// gives (in test mode not the ephemeral ones: they live by virtual clocks);
// the kernel logs faults and postpones the timer.
func (e *engine) fireDue(ctx context.Context) {
	tenants, all := e.h.TimerTenants()
	if all {
		e.fire(ctx, "")
		return
	}
	for _, t := range tenants {
		e.fire(ctx, t)
	}
}

// fire runs the fired timers of the tenant tenant ("" — of all).
func (e *engine) fire(ctx context.Context, tenant port.Tenant) {
	k := e.k
	for ctx.Err() == nil {
		ts, err := e.h.Timers().Lease(ctx, port.LeaseRequest{Tenant: tenant, Now: k.Clock().Now(tenant), Limit: timerBatch, TTL: kind.TimerLease})
		if err != nil {
			e.h.Log().Error("timers not selected", "error", err)
			return
		}
		for i := range ts {
			if res, err := k.Fire(ctx, &ts[i]); err == nil && res != nil {
				res.Release()
			}
		}
		if len(ts) < timerBatch {
			return
		}
	}
}
