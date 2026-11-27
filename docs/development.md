# Development and tests

```bash
go test ./...   # the kind on the engine's in-memory store (kind/kindtest): the roles, the timers
```

The end-to-end tests of the distribution (`reasonr-dist/e2e`) run the kind on PostgreSQL, MongoDB and Kafka.

`make check` runs gofmt, vet, staticcheck and the tests; `make modules` (part of `make test`) puts the auth module the taxi example requires into the module cache. A release is a tag `vX.Y.Z`.
