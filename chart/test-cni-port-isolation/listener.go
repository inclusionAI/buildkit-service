package main

import (
	"fmt"
	"net"
	"os"
	"time"
)

func main() {
	listener, err := net.Listen("tcp", "0.0.0.0:3306")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen on 3306: %v\n", err)
		os.Exit(1)
	}
	defer listener.Close()

	time.Sleep(15 * time.Second)
	if err := os.WriteFile("/result", []byte(os.Getenv("RUN_ID")+"\n"), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write result: %v\n", err)
		os.Exit(1)
	}
}
