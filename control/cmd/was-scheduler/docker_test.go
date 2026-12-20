//go:build integration

package main

import (
	"bufio"
	"encoding/base64"
	"fmt"
	"os"
	"testing"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// Each Docker peer owns its own test CA and private key. Exchange only public
// roots with the harness, then keep the Workload API alive until stdin closes.
func TestDockerWorkloadAgent(t *testing.T) {
	id := spiffeid.RequireFromString(os.Getenv("TEST_WORKLOAD_ID"))
	response := authority(t)(id)
	svid := response.Svids[0]
	fmt.Println(base64.StdEncoding.EncodeToString(svid.Bundle))
	input := bufio.NewScanner(os.Stdin)
	if !input.Scan() {
		t.Fatal("missing peer trust root")
	}
	root, err := base64.StdEncoding.DecodeString(input.Text())
	if err != nil {
		t.Fatal(err)
	}
	svid.Bundle = append(svid.Bundle, root...)
	agent(t, response)
	fmt.Println(os.Getenv("SPIFFE_ENDPOINT_SOCKET"))
	input.Scan()
}
