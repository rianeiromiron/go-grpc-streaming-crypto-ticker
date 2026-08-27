# Server-Side Streaming Crypto Ticker in Go

A Go gRPC application that demonstrates server-side streaming. One client request starts a finite stream of simulated cryptocurrency price updates.

## Features

- Server-side streaming: one request produces multiple responses.
- Simulated BTC and ETH price fluctuations.
- Sequence numbers and timestamps for every update.
- Clean stream completion through `io.EOF`.
- Server cancellation detection through the stream context.

## Project Structure

```text
proto/       Streaming contract and generated Go code
server/      gRPC server listening on 127.0.0.1:50052
client/      Client receiving five BTC updates
go.mod       Go module and dependency definitions
```

## Requirements

- Go 1.25 or later
- `protoc` and the Go Protocol Buffers plugins when regeneration is needed

## Run

Start the server:

```bash
go run server/main.go
```

In another terminal, start the client:

```bash
go run client/main.go
```

Regenerate the Protocol Buffers code with:

```bash
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative proto/cotizacion.proto
```

## License

MIT License.
