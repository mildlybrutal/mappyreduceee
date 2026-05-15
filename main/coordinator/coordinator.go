package main

import (
	"fmt"
	"os"
	"time"

	"github.com/mildlybrutal/mapreduce-impl/mr"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: coordinator <input files...>\n")
		os.Exit(1)
	}

	files := os.Args[1:]
	// For testing
	nReduce := 10

	c := mr.MakeCoordinator(files, nReduce)

	for !c.Done() {
		time.Sleep(time.Second)
	}
	time.Sleep(2 * time.Second)
	fmt.Println("coordinator: job finished, exiting")
}
