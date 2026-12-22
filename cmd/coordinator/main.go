package main

import (
	"flag"
	"log"

	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/common"
	"github.com/Vkartik-3/Fault-Tolerant-Distributed-Job-Scheduler/pkg/coordinator"
)

var (
	coordinatorPort = flag.String("coordinator_port", ":8080", "Port on which the Coordinator serves requests.")
)

func main() {
	flag.Parse()
	dbConnectionString := common.GetDBConnectionString()
	coordinator := coordinator.NewServer(*coordinatorPort, dbConnectionString)
	if err := coordinator.Start(); err != nil {
		log.Fatalf("Error while running coordinator: %+v", err)
	}
}
