# Run your first remote query

One Go process hosts a Ferret runtime and another sends it an FQL query.
The host listens on `127.0.0.1` and the example uses a plaintext,
unauthenticated connection for local development. Use the
[security guide](security.md) when exposing a runtime to other machines.

## Set up the Go module

Use Go 1.26 or later for this example. Wire's own minimum is declared in
[its go.mod](../go.mod).

```sh
mkdir wire-quickstart
cd wire-quickstart
go mod init example.com/wire-quickstart
go get github.com/MontFerret/wire/server@v1.0.0-alpha.6 github.com/MontFerret/wire/client@v1.0.0-alpha.6
go get github.com/MontFerret/ferret/v2/uapi@v2.0.0-alpha.63
mkdir -p host query
```

## Start the Ferret host

Save this as `host/main.go`. The host creates and owns the runtime. Wire
borrows it and serves it at the TCP address passed to `Run`.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"

	"github.com/MontFerret/ferret/v2/uapi"
	"github.com/MontFerret/wire/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := serve(ctx); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context) (err error) {
	runtime, err := uapi.New("v2.0.0-alpha.63")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, runtime.Close()) }()

	host, err := server.New(runtime)
	if err != nil {
		return err
	}

	err = host.Run(ctx, "127.0.0.1:50051")
	if errors.Is(err, context.DeadlineExceeded) {
		// Wait for Wire's cleanup to settle before closing the borrowed runtime.
		err = errors.Join(err, host.Shutdown(context.Background()))
	}

	return err
}
```

From the module directory, start the host and leave it running in the first terminal.

```sh
go run ./host
```

## Run a query from the client

Save this as `query/main.go`. The client explicitly opts into plaintext for
this loopback example. `client.New` waits for the Wire handshake and returns
an `api.Runtime`. The same context stays active until the query output has
been collected.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/MontFerret/api"
	"github.com/MontFerret/wire/client"
)

func main() {
	if err := query(); err != nil {
		log.Fatal(err)
	}
}

func query() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	remote, err := client.New(ctx, "127.0.0.1:50051", client.WithInsecure())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, remote.Close()) }()

	output, err := remote.Run(ctx,
		api.NewAnonymousSource("return @message"),
		api.WithParam("message", "hello from Wire"),
		api.WithOutputContentType("application/json"),
	)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, output.Close()) }()

	content, err := output.Collect(ctx)
	if err != nil {
		return err
	}

	if content == nil {
		return errors.New("query returned no content")
	}

	_, err = fmt.Println(string(content.Data))

	return err
}
```

In a second terminal, switch to the same module directory and run the client.

```sh
go run ./query
```

Expected output

```text
"hello from Wire"
```

Press Ctrl+C in the host terminal to shut it down.

## Where to go next

- [Compile once and reuse a plan](client.md#example) when you run the same query with different parameters.
- [Stream query output](client.md#consuming-without-materializing) when you want to process chunks as they arrive.
- [Debug a query](client.md#debugger) with breakpoints, stepping, and variable inspection.
- [Configure your transport](security.md) for TLS, authentication, a custom gRPC channel, or a private Unix socket.
- [Read the serving lifecycle](architecture.md#public-serving-lifecycle) for shutdown deadlines and runtime ownership.

For upgrades, see the [client migration notes](client.md#migration) and
[peer compatibility](protocol.md#service-declaration-and-compatibility).
Older hosts that used `server.Runtime` or `execution.Identity` now use
`api.Runtime` and `server.RuntimeIdentity`, respectively.
