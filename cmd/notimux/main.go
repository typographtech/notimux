// Command notimux runs the notification muxer.
//
// This is an M0 scaffolding placeholder: the real server arrives with
// milestone M1 (see ROADMAP.md). It exists so that go build, go vet, and CI
// have something real to run against until then.
package main

import "fmt"

// version is set at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	fmt.Printf("notimux %s — pre-M1 scaffolding; see ROADMAP.md\n", version)
}
