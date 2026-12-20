package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/urfave/cli/v2"

	"was/control/internal/local"
)

const maxDeployWasmBytes = 360 << 10

type deployment struct {
	Name          string  `json:"name"`
	Module        []byte  `json:"wasm_b64"`
	CreateOnly    bool    `json:"create_only,omitempty"`
	IfRevision    string  `json:"if_revision,omitempty"`
	SameInterface bool    `json:"require_same_interface,omitempty"`
	Class         string  `json:"class"`
	Stateful      bool    `json:"stateful"`
	Deadline      *uint64 `json:"deadline_us,omitempty"`
	MaxQueue      *uint64 `json:"max_queue_us,omitempty"`
	Fuel          *uint64 `json:"fuel,omitempty"`
	Concurrency   *uint64 `json:"concurrency,omitempty"`
}

func optionalUint(c *cli.Context, flag string) *uint64 {
	if !c.IsSet(flag) {
		return nil
	}
	value := c.Uint64(flag)
	return &value
}

func deployFunc(client *http.Client, endpoint, wasmPath string, req deployment) ([]byte, error) {
	module, err := readModule(wasmPath)
	if err != nil {
		return nil, err
	}
	req.Module = module
	encoded, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	return postDeployment(client, endpoint, encoded)
}

func readModule(wasmPath string) ([]byte, error) {
	file, err := os.Open(wasmPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	module, err := io.ReadAll(io.LimitReader(file, maxDeployWasmBytes+1))
	if err != nil {
		return nil, err
	}
	if len(module) > maxDeployWasmBytes {
		return nil, fmt.Errorf("wasm module exceeds %d byte deploy limit", maxDeployWasmBytes)
	}
	return module, nil
}

type deploymentError struct {
	code    int
	message string
}

func (e *deploymentError) Error() string { return e.message }

func postDeployment(client *http.Client, endpoint string, encoded []byte) ([]byte, error) {
	resp, err := client.Post(endpoint, "application/json", bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return nil, &deploymentError{resp.StatusCode, fmt.Sprintf("%s: %s", resp.Status, bytes.TrimSpace(data))}
	}
	return data, nil
}

func deleteFunc(client *http.Client, host, name string) ([]byte, error) {
	req, err := http.NewRequest("DELETE", local.Base(host)+"/functions/"+name, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
	}
	return data, nil
}
