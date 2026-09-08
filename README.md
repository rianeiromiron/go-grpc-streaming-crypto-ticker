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

## Descripción línea por línea del código

### `proto/cotizacion.proto`

```proto
1  syntax = "proto3";
```
Declara que este archivo usa la versión 3 del lenguaje de Protocol Buffers.

```proto
3  package cotizacion;
```
Define el paquete `cotizacion` dentro del propio `.proto`, usado para evitar colisiones de nombres entre mensajes de distintos archivos `.proto`.

```proto
5  option go_package = "proyecto2/proto/cotizacion";
```
Indica al generador de Go en qué ruta de import debe ubicarse el código generado (`cotizacion.pb.go` y `cotizacion_grpc.pb.go`).

```proto
8  service CotizacionService {
9      rpc TransmitirPrecios (PrecioRequest) returns (stream PrecioResponse);
11 }
```
Declara el servicio `CotizacionService` con el método `TransmitirPrecios`. La palabra clave `stream` aparece únicamente en la respuesta, lo que convierte esta llamada en **server-side streaming**: una única petición del cliente hace que el servidor devuelva múltiples respuestas a través del mismo canal, en lugar de una sola.

```proto
15 message PrecioRequest {
16     string cripto = 1;
17     int32 cantidad_updates = 2;
18 }
```
Mensaje de petición: `cripto` indica el activo a cotizar (por ejemplo `"BTC"` o `"ETH"`) y `cantidad_updates` cuántas actualizaciones quiere recibir el cliente antes de que el servidor cierre el stream. Los números `1` y `2` son las *tags* de campo usadas en la codificación binaria, no valores ni índices de array.

```proto
21 message PrecioResponse {
22     string cripto = 1;
23     double precio = 2;
24     string timestamp = 3;
25     int32 secuencia = 4;
26 }
```
Mensaje de respuesta que el servidor emite repetidamente: el activo cotizado, el precio simulado, la hora de la emisión y un número de secuencia (`1`, `2`, `3`...) para que el cliente sepa qué actualización está recibiendo.

### `server/main.go`

```go
3  import (
4      "log"
5      "math/rand"
6      "net"
7      "time"
9      pb "proyecto2/proto"
11     "google.golang.org/grpc"
12 )
```
Importa las librerías estándar necesarias (logging, números aleatorios, red y tiempo), el paquete generado a partir del `.proto` (con alias `pb`) y el paquete núcleo de gRPC.

```go
14 type servidorCotizaciones struct {
15     pb.UnimplementedCotizacionServiceServer
16 }
```
Define el tipo que implementará el servicio. Al embeber `UnimplementedCotizacionServiceServer`, el struct satisface la interfaz `CotizacionServiceServer` aunque no implemente todos sus métodos, lo que da compatibilidad hacia adelante si el `.proto` agrega nuevos métodos en el futuro.

```go
19 func (s *servidorCotizaciones) TransmitirPrecios(req *pb.PrecioRequest, stream pb.CotizacionService_TransmitirPreciosServer) error {
```
Implementación del método de streaming. A diferencia de una RPC unaria, no recibe un `context.Context` explícito ni retorna una respuesta: recibe un objeto `stream` que representa el canal abierto hacia el cliente, y a través de él se envían todas las respuestas. El `error` que retorna la función es el que cierra el stream (`nil` = cierre exitoso).

```go
20     log.Printf("📥 Servidor: Cliente solicitó %d actualizaciones para '%s'\n", req.GetCantidadUpdates(), req.GetCripto())
```
Registra en consola la petición recibida, usando los getters generados (`GetCantidadUpdates`, `GetCripto`) porque son *nil-safe*.

```go
23     precioBase := 65000.0
24     if req.GetCripto() == "ETH" {
25         precioBase = 3500.0
26     }
```
Define un precio base simulado según la criptomoneda solicitada; cualquier valor distinto de `"ETH"` usa el precio base de BTC.

```go
28     for i := int32(1); i <= req.GetCantidadUpdates(); i++ {
```
Bucle que genera una actualización por cada iteración, desde `1` hasta la cantidad solicitada por el cliente. Este bucle es el corazón del streaming: cada vuelta produce y envía un mensaje independiente.

```go
30         if err := stream.Context().Err(); err != nil {
31             log.Printf("⚠️ Servidor: Cliente canceló la transmisión: %v\n", err)
32             return err
33         }
```
Antes de generar cada dato, comprueba si el contexto del stream ya terminó (por ejemplo, porque el cliente cerró la conexión o canceló la llamada). Si es así, corta el bucle de inmediato en lugar de seguir generando datos que nadie va a recibir.

```go
36         fluctuacion := (rand.Float64() - 0.5) * 0.03
37         precioActual := precioBase * (1 + fluctuacion)
```
Simula una variación aleatoria de precio de entre -1.5 % y +1.5 % sobre el precio base, para que cada tick sea distinto.

```go
39         respuesta := &pb.PrecioResponse{
40             Cripto:    req.GetCripto(),
41             Precio:    precioActual,
42             Timestamp: time.Now().Format("15:04:05.000"),
43             Secuencia: i,
44         }
```
Arma el mensaje `PrecioResponse` de esta iteración con la criptomoneda, el precio simulado, la hora exacta con milisegundos y el número de secuencia `i`.

```go
47         if err := stream.Send(respuesta); err != nil {
48             log.Printf("❌ Error al enviar dato por el stream: %v\n", err)
49             return err
50         }
```
`stream.Send` es la llamada que efectivamente empuja el mensaje al cliente por el canal abierto, sin cerrar la conexión. Si falla (por ejemplo, porque el cliente se desconectó), se corta el bucle retornando el error.

```go
55         time.Sleep(1 * time.Second)
56     }
```
Espera un segundo antes de generar la siguiente actualización, simulando una cotización que llega en tiempo real en lugar de enviar todo de golpe.

```go
58     log.Println("✅ Servidor: Transmisión finalizada con éxito.")
59     return nil
```
Una vez enviadas todas las actualizaciones solicitadas, retorna `nil`. Esto le indica a gRPC que cierre el stream de forma normal (el cliente lo verá como `io.EOF`).

```go
63     puerto := "127.0.0.1:50052"
```
Punto de entrada del servidor. Nótese que usa el puerto `50052`, distinto del `50051` de `proyecto1`, para poder correr ambos servidores a la vez.

```go
65     listener, err := net.Listen("tcp", puerto)
66     if err != nil {
67         log.Fatalf("❌ Error al abrir puerto %s: %v", puerto, err)
68     }
```
Abre un socket TCP en el puerto indicado. Si el puerto ya está en uso o no se puede enlazar, el programa termina con `log.Fatalf`.

```go
70     grpcServer := grpc.NewServer()
71     pb.RegisterCotizacionServiceServer(grpcServer, &servidorCotizaciones{})
```
Crea el servidor gRPC y registra la implementación `servidorCotizaciones`, asociando el servicio `CotizacionService` a esa instancia.

```go
74     if err := grpcServer.Serve(listener); err != nil {
75         log.Fatalf("❌ Error al servir gRPC: %v", err)
76     }
```
Pone al servidor a aceptar y atender conexiones entrantes. Es una llamada bloqueante: el proceso queda corriendo aquí, manejando streams, hasta que el servidor se detenga o falle.

### `client/main.go`

```go
14 func main() {
15     direccionServidor := "127.0.0.1:50052"
```
Punto de entrada del cliente. La dirección debe coincidir con la del servidor (puerto `50052`).

```go
17     conn, err := grpc.NewClient(direccionServidor, grpc.WithTransportCredentials(insecure.NewCredentials()))
18     if err != nil {
19         log.Fatalf("❌ No se pudo conectar: %v", err)
20     }
21     defer conn.Close()
```
Crea la conexión gRPC hacia el servidor. `insecure.NewCredentials()` desactiva TLS, válido aquí porque la comunicación es local; en producción se usarían credenciales TLS. `defer conn.Close()` garantiza que la conexión se cierre al terminar `main`.

```go
23     cliente := pb.NewCotizacionServiceClient(conn)
```
Crea el *stub* del cliente: expone `TransmitirPrecios` como una función de Go, ocultando los detalles de serialización y transporte.

```go
26     peticion := &pb.PrecioRequest{
27         Cripto:          "BTC",
28         CantidadUpdates: 5,
29     }
```
Construye la petición: pide 5 actualizaciones de precio de BTC.

```go
34     stream, err := cliente.TransmitirPrecios(context.Background(), peticion)
35     if err != nil {
36         log.Fatalf("❌ Error al iniciar stream: %v", err)
37     }
```
Inicia la llamada de streaming. A diferencia de una RPC unaria, esto no devuelve la respuesta final sino un objeto `stream` desde el que se irán leyendo los mensajes a medida que el servidor los envíe. El `error` en este punto solo indica fallos al **iniciar** la llamada, no errores durante la transmisión.

```go
40     for {
```
Bucle infinito que se repite mientras el stream siga abierto; se rompe explícitamente al detectar el fin de la transmisión.

```go
42         respuesta, err := stream.Recv()
```
`stream.Recv()` bloquea la ejecución hasta que llega el siguiente mensaje del servidor (o hasta que el stream se cierra).

```go
45         if err == io.EOF {
46             log.Println("🏁 Cliente: El servidor cerró la transmisión (Fin de stream).")
47             break
48         }
49         if err != nil {
50             log.Fatalf("❌ Error recibiendo del stream: %v", err)
51         }
```
`io.EOF` es la señal estándar de Go que indica que el servidor terminó de emitir datos y cerró el canal correctamente; en ese caso se sale del bucle sin tratarlo como error. Cualquier otro error (por ejemplo, pérdida de conexión) sí se considera fallo y termina el programa.

```go
53     log.Printf("📊 Tick #%d: %s = $%.2f (Hora: %s)\n",
54         respuesta.GetSecuencia(),
55         respuesta.GetCripto(),
56         respuesta.GetPrecio(),
57         respuesta.GetTimestamp(),
58     )
```
Por cada mensaje recibido, imprime en consola el número de tick, la criptomoneda, el precio simulado y la hora, usando de nuevo los getters generados por ser *nil-safe*.

## License

MIT License.
