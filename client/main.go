package main

import (
	"context"
	"io"
	"log"

	pb "proyecto2/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	direccionServidor := "127.0.0.1:50052"

	conn, err := grpc.NewClient(direccionServidor, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("❌ No se pudo conectar: %v", err)
	}
	defer conn.Close()

	cliente := pb.NewCotizacionServiceClient(conn)

	// Solicitamos 5 actualizaciones de BTC
	peticion := &pb.PrecioRequest{
		Cripto:          "BTC",
		CantidadUpdates: 5,
	}

	log.Printf("📡 Cliente: Solicitando transmisión para %s (%d ticks)...\n", peticion.GetCripto(), peticion.GetCantidadUpdates())

	// 1. Iniciamos la llamada RPC de Streaming
	stream, err := cliente.TransmitirPrecios(context.Background(), peticion)
	if err != nil {
		log.Fatalf("❌ Error al iniciar stream: %v", err)
	}

	// 2. Bucle para recibir cada dato que emita el servidor
	for {
		// Recv() se bloquea hasta recibir el siguiente dato del servidor
		respuesta, err := stream.Recv()

		// io.EOF indica que el servidor terminó de transmitir y cerró el canal
		if err == io.EOF {
			log.Println("🏁 Cliente: El servidor cerró la transmisión (Fin de stream).")
			break
		}
		if err != nil {
			log.Fatalf("❌ Error recibiendo del stream: %v", err)
		}

		log.Printf("📊 Tick #%d: %s = $%.2f (Hora: %s)\n",
			respuesta.GetSecuencia(),
			respuesta.GetCripto(),
			respuesta.GetPrecio(),
			respuesta.GetTimestamp(),
		)
	}
}
