# Roles

The kind adds its roles to the host's `api` (the ingress) and `dispatch` (the bus from the event store); `reasonrd --roles` chooses them, by default — all.

| Role | What it does |
|---|---|
| `timers` | Every second (`TimerInterval`) leases the fired timers of the main store (`port.TimerSource`, a lease of `port.TimerLease`) and runs their commands with the host's kernel. Several instances share the timers by the leases; a fault postpones the timer. In test mode only the ordinary tenants (`Host.TimerTenants`): the ephemeral ones live by virtual clocks and fire through `/_test/{tenant}/clock` |
| `dispatch` | The effect stream of the main store's outbox (`Host.Effects`): asynchronous projections, the event store, the forget log, the ACL reactions of the bounded contexts of other processes (`contexts:`), the external requests and fake calls. Cursors and leases are the store's coordinator (`Host.Coordinator`); a unit of work with external requests wakes the sender (`Host.OnRequests`) |

## Commands

| Command | What it does |
|---|---|
| `reasonrd timers retry --config engine.yaml --model <module> [--tenant t]` | The dead timers of the main store (they failed every attempt) go back to work |
| `reasonrd dispatch retry --config engine.yaml --model <module> [--consumer c]` | The dead letters of the main store's effect stream are delivered again after the recipient is fixed; the delivered ones are deleted |
