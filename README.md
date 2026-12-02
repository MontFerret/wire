# Ferret Wire

Ferret Wire lets a Go application expose a configured
[Unified Ferret API](https://github.com/MontFerret/api) runtime over gRPC.
A client gets an `api.Runtime` it can use to run FQL, reuse compiled queries,
or debug them from another process.

## Quickstart

Add Wire to your Go module.

```sh
go get github.com/MontFerret/wire/client github.com/MontFerret/wire/server
```

[Run your first remote query](docs/getting-started.md) with a local Ferret host
and a separate Go client. If you already have a runtime or a Wire endpoint,
start with the API for your side of the connection.

| I want to… | Start here |
| --- | --- |
| Expose a configured runtime | [Start a host](docs/getting-started.md#start-the-ferret-host) with `server.New` and `Run`. Your application owns the runtime. |
| Run a query against a Wire endpoint | [Connect with `client.New`](docs/getting-started.md#run-a-query-from-the-client), call `Runtime.Run`, and collect or stream the result. |
| Reuse an existing gRPC connection | [Connect with `client.From`](docs/security.md#caller-configured-transport). Your application owns the gRPC channel. |

The Go client uses TLS by default. The quickstart explicitly enables plaintext
on loopback. For TLS, mutual TLS, or token authentication, see the
[security guide](docs/security.md).

## Documentation

- [Client API](docs/client.md) covers reusable plans, sessions, streamed output, debugging, and cleanup.
- [Security and transports](docs/security.md) covers credentials, middleware, and custom listeners.
- [Architecture](docs/architecture.md) and [protocol reference](docs/protocol.md) describe ownership, lifecycle, limits, and compatibility.

## Development

See [local verification](docs/development.md#verification) for build, test, and
lint commands and [review guidance](REVIEW.md) for preparing changes.
