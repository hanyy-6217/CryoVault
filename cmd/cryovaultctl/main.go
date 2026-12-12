package main

import (
	"encoding/json"
	"fmt"
	"os"

	"cryovault/internal/resource"
)

const usage = "Usage: cryovaultctl drive list | cryovaultctl inventory"

func main() {
	args := os.Args[1:]
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Println(usage)
		return
	}
	var result any
	var err error
	switch {
	case len(args) == 2 && args[0] == "drive" && args[1] == "list":
		result, err = resource.DiscoverTapeDrives("/sys")
	case len(args) == 1 && args[0] == "inventory":
		result, err = resource.DiscoverInventory("/sys")
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: discover devices: %v\n", err)
		os.Exit(1)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: write inventory: %v\n", err)
		os.Exit(1)
	}
}
