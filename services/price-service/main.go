package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "price-service/proto"

	_ "github.com/lib/pq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
)

// Price guarda el precio actual de un par de monedas
type Price struct {
	ID        int       `json:"id"`
	Symbol    string    `json:"symbol"`
	Price     float64   `json:"price"`
	UpdatedAt time.Time `json:"updated_at"`
}

var db *sql.DB

// hostname identifica a ESTA réplica (en Docker es el id corto del contenedor).
var hostname, _ = os.Hostname()

// withInstance agrega el header X-Instance para ver qué réplica contestó.
func withInstance(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Instance", hostname)
		h(w, r)
	}
}

// initDB se conecta a la base de datos ÚNICA (PostgreSQL) compartida por todas
// las réplicas. Las tablas y los precios iniciales los crea db/init.sql.
func initDB() {
	var err error
	db, err = sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal("Error abriendo la base de datos:", err)
	}
	if err = db.Ping(); err != nil {
		log.Fatal("No se pudo conectar a PostgreSQL:", err)
	}

	log.Printf("Conectado a PostgreSQL (réplica %s).", hostname)
}

// simulateMarket mueve los precios cada ~5 s.
//
// Con 3 réplicas corriendo este mismo bucle, los precios se moverían 3 veces
// por tick. Para evitarlo, el UPDATE solo aplica si el precio no se movió en
// los últimos 4 s: la primera réplica que llega gana el tick, y a las demás
// el UPDATE les devuelve 0 filas (no hacen nada ni publican nada).
func simulateMarket() {
	for {
		time.Sleep(5 * time.Second)

		rows, err := db.Query("SELECT id, symbol FROM prices")
		if err != nil {
			log.Printf("[mercado] error leyendo precios: %v", err)
			continue
		}
		type row struct {
			id     int
			symbol string
		}
		var all []row
		for rows.Next() {
			var r row
			rows.Scan(&r.id, &r.symbol)
			all = append(all, r)
		}
		rows.Close()

		for _, r := range all {
			change := (rand.Float64() - 0.5) * 0.01 // ±0.5 %
			now := time.Now()

			var newPrice float64
			err := db.QueryRow(`UPDATE prices
				SET price = price * (1 + $1::float8), updated_at = $2::timestamptz
				WHERE id = $3 AND updated_at < $2::timestamptz - interval '4 seconds'
				RETURNING price`, change, now, r.id).Scan(&newPrice)
			if err == sql.ErrNoRows {
				continue // otra réplica ya movió este precio en este tick
			}
			if err != nil {
				log.Printf("[mercado] error actualizando %s: %v", r.symbol, err)
				continue
			}

			// Kafka: cada precio nuevo es un evento. Un mensaje por símbolo,
			// con el símbolo como key para que no se desordenen entre sí.
			publishEvent(TopicPricesUpdated, r.symbol, map[string]interface{}{
				"symbol":     r.symbol,
				"price":      newPrice,
				"updated_at": now,
			})
		}
	}
}

// ─── gRPC server ──────────────────────────────────────────────────────────────

type priceGRPCServer struct {
	pb.UnimplementedPriceServiceServer
}

func (s *priceGRPCServer) ListPrices(_ context.Context, _ *pb.ListPricesRequest) (*pb.ListPricesResponse, error) {
	rows, err := db.Query("SELECT id, symbol, price, updated_at FROM prices")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var prices []*pb.PriceResponse
	for rows.Next() {
		var (
			id        int
			symbol    string
			price     float64
			updatedAt time.Time
		)
		rows.Scan(&id, &symbol, &price, &updatedAt)
		prices = append(prices, &pb.PriceResponse{
			Id:        int32(id),
			Symbol:    symbol,
			Price:     price,
			UpdatedAt: updatedAt.Format(time.RFC3339),
		})
	}
	return &pb.ListPricesResponse{Prices: prices}, nil
}

// instanceInterceptor manda el hostname de la réplica en un header gRPC,
// para que el gateway pueda mostrar quién atendió la llamada.
func instanceInterceptor(ctx context.Context, req interface{}, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (interface{}, error) {
	grpc.SetHeader(ctx, metadata.Pairs("x-instance", hostname))
	return h(ctx, req)
}

func startGRPC() {
	lis, err := net.Listen("tcp", ":9092")
	if err != nil {
		log.Fatalf("gRPC listen error: %v", err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(instanceInterceptor))
	pb.RegisterPriceServiceServer(srv, &priceGRPCServer{})
	reflection.Register(srv)
	log.Println("price-service gRPC corriendo en :9092")
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("gRPC serve error: %v", err)
	}
}

// ─── HTTP handlers ────────────────────────────────────────────────────────────

func getPrices(w http.ResponseWriter, r *http.Request) {
	rows, err := db.Query("SELECT id, symbol, price, updated_at FROM prices")
	if err != nil {
		http.Error(w, "Error leyendo precios", http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	prices := []Price{}
	for rows.Next() {
		var p Price
		rows.Scan(&p.ID, &p.Symbol, &p.Price, &p.UpdatedAt)
		prices = append(prices, p)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(prices)
}

func registerConsul() {
	consulAddr := os.Getenv("CONSUL_ADDR")
	if consulAddr == "" {
		// En Kubernetes no hay Consul: el service discovery lo hace el clúster.
		return
	}
	payload := map[string]interface{}{
		"ID":      "price-service-" + hostname,
		"Name":    "price-service",
		"Address": hostname,
		"Port":    8082,
		"Check": map[string]string{
			"HTTP":     "http://" + hostname + ":8082/health",
			"Interval": "10s",
			"Timeout":  "3s",
		},
	}
	body, _ := json.Marshal(payload)
	for i := 0; i < 10; i++ {
		req, _ := http.NewRequest(http.MethodPut, "http://"+consulAddr+"/v1/agent/service/register", bytes.NewBuffer(body))
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Do(req)
		if err == nil && resp.StatusCode == 200 {
			log.Println("Registrado en Consul correctamente")
			return
		}
		log.Printf("Esperando Consul... intento %d/10", i+1)
		time.Sleep(3 * time.Second)
	}
	log.Println("No se pudo registrar en Consul (el servicio seguirá funcionando)")
}

func deregisterConsul() {
	consulAddr := os.Getenv("CONSUL_ADDR")
	if consulAddr == "" {
		// En Kubernetes no hay Consul: el service discovery lo hace el clúster.
		return
	}
	req, _ := http.NewRequest(http.MethodPut, "http://"+consulAddr+"/v1/agent/service/deregister/price-service-"+hostname, nil)
	client := &http.Client{Timeout: 3 * time.Second}
	client.Do(req)
	log.Println("Desregistrado de Consul")
}

func main() {
	initDB()

	// Kafka: este servicio solo produce (publica en prices.updated).
	initKafka("price-service")

	go simulateMarket()
	go registerConsul()
	go startGRPC()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-quit
		deregisterConsul()
		os.Exit(0)
	}()

	http.HandleFunc("/prices", withInstance(getPrices))
	http.HandleFunc("/health", withInstance(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `{"status":"ok","service":"price-service"}`)
	}))

	log.Println("price-service HTTP corriendo en :8082")
	log.Fatal(http.ListenAndServe(":8082", nil))
}
