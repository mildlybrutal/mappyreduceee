package main

import (
	"fmt"
	"os"
	"plugin"

	"github.com/mildlybrutal/mapreduce-impl/mr"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "Usage: worker <plugin.so>\n")
		os.Exit(1)
	}

	// load the plugin (e.g. wc.so) from disk
	mapf, reducef := loadPlugin(os.Args[1])
	mr.Worker(mapf, reducef)
}

// Opens the .so file and pulls out the Map and Reduce symbols.
func loadPlugin(filename string) (mr.MapFunc, mr.ReduceFunc) {
	p, err := plugin.Open(filename)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot load plugin %v: %v\n", filename, err)
		os.Exit(1)
	}
	mapSym, err := p.Lookup("Map")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot find Map in plugin: %v\n", err)
		os.Exit(1)
	}

	reduceSym, err := p.Lookup("Reduce")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot find Reduce in plugin: %v\n", err)
		os.Exit(1)
	}
	mapf := mapSym.(func(string, string) []mr.KeyValue)
	reducef := reduceSym.(func(string, []string) string)

	return mapf, reducef
}
