package main

import (
	"log"
	"math/rand"
	"net"
	"time"

	pb "proyecto2/proto"

	"google.golang.org/grpc"
)

type servidorCotizaciones struct {
	pb.UnimplementedCotizacionServiceServer
}

// Implementamos el método de streaming del servidor
func (s *servidorCotizaciones) TransmitirPrecios(req *pb.PrecioRequest, stream pb.CotizacionService_TransmitirPreciosServer) error {
	log.Printf("📥 Servidor: Cliente solicitó %d actualizaciones para '%s'\n", req.GetCantidadUpdates(), req.GetCripto())

	// Precio base simulado
	precioBase := 65000.0
	if req.GetCripto() == "ETH" {
		precioBase = 3500.0
	}

	for i := int32(1); i <= req.GetCantidadUpdates(); i++ {
		// Verificamos si el cliente canceló la conexión
		if err := stream.Context().Err(); err != nil {
			log.Printf("⚠️ Servidor: Cliente canceló la transmisión: %v\n", err)
			return err
		}

		// Simulamos fluctuación aleatoria del precio (+- 1.5%)
		fluctuacion := (rand.Float64() - 0.5) * 0.03
		precioActual := precioBase * (1 + fluctuacion)

		respuesta := &pb.PrecioResponse{
			Cripto:    req.GetCripto(),
			Precio:    precioActual,
			Timestamp: time.Now().Format("15:04:05.000"),
			Secuencia: i,
		}

		// ENVIAMOS UN MENSAJE POR EL STREAM
		if err := stream.Send(respuesta); err != nil {
			log.Printf("❌ Error al enviar dato por el stream: %v\n", err)
			return err
		}

		log.Printf("📤 Servidor: Emitido [%d/%d] %s = $%.2f\n", i, req.GetCantidadUpdates(), req.GetCripto(), precioActual)

		// Esperamos 1 segundo antes de emitir el siguiente dato
		time.Sleep(1 * time.Second)
	}

	log.Println("✅ Servidor: Transmisión finalizada con éxito.")
	return nil // Retornar nil cierra el stream con el cliente indicando fin
}

func main() {
	puerto := "127.0.0.1:50052"

	listener, err := net.Listen("tcp", puerto)
	if err != nil {
		log.Fatalf("❌ Error al abrir puerto %s: %v", puerto, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterCotizacionServiceServer(grpcServer, &servidorCotizaciones{})

	log.Printf("🚀 Servidor gRPC (Streaming) escuchando en %s...\n", puerto)
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("❌ Error al servir gRPC: %v", err)
	}
}
