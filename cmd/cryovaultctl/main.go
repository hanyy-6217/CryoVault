package main

import (
	"encoding/json"
	"fmt"
	"os"

	"cryovault/internal/resource"
)

const usage = "Usage: cryovaultctl drive list"

func main() {
	args := os.Args[1:]
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Println(usage)
		return
	}
	if len(args) != 2 || args[0] != "drive" || args[1] != "list" {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}

	drives, err := resource.DiscoverTapeDrives("/sys")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: discover tape drives: %v\n", err)
		os.Exit(1)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(drives); err != nil {
		fmt.Fprintf(os.Stderr, "cryovaultctl: write drive list: %v\n", err)
		os.Exit(1)
	}
}
