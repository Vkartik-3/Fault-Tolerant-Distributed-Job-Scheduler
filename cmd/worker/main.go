package main

import (
	"flag"
	"log"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/worker"
)

var (
	serverPort      = flag.String("worker_port", "", "Port on which the Worker serves requests.")
	coordinatorPort = flag.String("coordinator", ":8080", "Network address of the Coordinator.")
)

func main() {
	flag.Parse()

	worker := worker.NewServer(*serverPort, *coordinatorPort)
	if err := worker.Start(); err != nil {
		log.Fatalf("Error while running worker: %+v", err)
	}
}
