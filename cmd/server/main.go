package main

import (
	"log"
	"net/http"
	"os"

	"telemetry/internal/delivery"
	"telemetry/internal/pipeline"
	"telemetry/internal/store"
	"telemetry/internal/transport"
)

func main() {
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":8080"
	}
	service := pipeline.New(store.NewMemory(), &delivery.MemorySink{})
	log.Printf("telemetry service listening on %s", addr)
	if err := http.ListenAndServe(addr, transport.New(service).Routes()); err != nil {
		log.Fatal(err)
	}
}
