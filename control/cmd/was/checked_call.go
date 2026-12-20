package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
)

// Prepare once so that rollout probes and load tests check the same output
// contract, including exact 64-bit WIT values.
type checkedCall func(string, *invocationResult) error

func decodeRecord(text string) (any, error) {
	// Preserve all 64 bits of WIT integers. Map order is immaterial.
	if !json.Valid([]byte(text)) {
		return nil, errors.New("invalid WIT JSON")
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var value any
	err := decoder.Decode(&value)
	return value, err
}

func prepareCall(client *http.Client, name, abi, arg, want string, check bool) (checkedCall, error) {
	mismatch := errors.New("invocation result differs from -expect")
	var input, expected int64
	var payload *string
	var record any
	var err error
	switch abi {
	case "raw":
		if !check {
			return nil, errors.New("raw bench requires -expect with the expected hex bytes")
		}
		requestBytes, e1 := hex.DecodeString(arg)
		responseBytes, e2 := hex.DecodeString(want)
		if e1 != nil || e2 != nil || len(requestBytes) > 64<<10 || len(responseBytes) > 64<<10 {
			return nil, errors.New("raw bench requires hexadecimal input and output up to 64 KiB each")
		}
		return func(host string, t *invocationResult) error {
			data, err := rawRequest(client, host, name, requestBytes, t)
			if err != nil {
				return err
			}
			if !bytes.Equal(data, responseBytes) {
				return mismatch
			}
			return nil
		}, nil
	case "i32":
		input, err = strconv.ParseInt(arg, 10, 32)
		if err == nil && check {
			expected, err = strconv.ParseInt(want, 10, 32)
		}
	case "bytes", "wit":
		payload = &arg
		if check && abi == "wit" {
			record, err = decodeRecord(want)
		}
	default:
		return nil, fmt.Errorf("unknown benchmark ABI %q", abi)
	}
	if err != nil {
		return nil, err
	}
	return func(host string, t *invocationResult) error {
		if _, err := request(client, host, "bench", name, input, payload, t); err != nil {
			return err
		}
		if t.Execution < 0 || t.Elapsed < t.Execution {
			return errors.New("missing or inconsistent worker timings")
		}
		if !check {
			return nil
		}
		switch abi {
		case "i32":
			if t.Output == nil || int64(*t.Output) != expected {
				return mismatch
			}
		case "bytes":
			if t.OutputPayload == nil || *t.OutputPayload != want {
				return mismatch
			}
		case "wit":
			if t.OutputPayload == nil {
				return mismatch
			}
			got, err := decodeRecord(*t.OutputPayload)
			if err != nil || !reflect.DeepEqual(got, record) {
				return mismatch
			}
		}
		return nil
	}, nil
}
