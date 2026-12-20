package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInitProjectTemplates(t *testing.T) {
	dir := t.TempDir()

	// Rust bytes ABI template
	if err := initProject(dir, "my-fn", "rust", "bytes"); err != nil {
		t.Fatal(err)
	}
	lib, err := os.ReadFile(filepath.Join(dir, "my-fn", "src", "lib.rs"))
	if err != nil || !strings.Contains(string(lib), "fn run_bytes") {
		t.Fatalf("missing run_bytes in rust template: %v", err)
	}
	// Refuses to overwrite existing directory
	if err := initProject(dir, "my-fn", "rust", "bytes"); err == nil {
		t.Fatal("expected error when directory already exists")
	}

	// Rust i32 ABI template
	if err := initProject(dir, "inc-rs", "rust", "i32"); err != nil {
		t.Fatal(err)
	}
	libI32, err := os.ReadFile(filepath.Join(dir, "inc-rs", "src", "lib.rs"))
	if err != nil || !strings.Contains(string(libI32), "fn run(x: i32)") {
		t.Fatalf("missing run(i32) in rust i32 template: %v", err)
	}

	// C++ bytes ABI template
	if err := initProject(dir, "upper-cpp", "cpp", "bytes"); err != nil {
		t.Fatal(err)
	}
	cpp, err := os.ReadFile(filepath.Join(dir, "upper-cpp", "main.cpp"))
	if err != nil || !strings.Contains(string(cpp), "run_bytes") {
		t.Fatalf("missing run_bytes in cpp template: %v", err)
	}

	// TinyGo bytes ABI template
	if err := initProject(dir, "tiny-fn", "tinygo", "bytes"); err != nil {
		t.Fatal(err)
	}
	tg, err := os.ReadFile(filepath.Join(dir, "tiny-fn", "main.go"))
	if err != nil || !strings.Contains(string(tg), "//export run_bytes") {
		t.Fatalf("missing //export run_bytes in tinygo template: %v", err)
	}

	// Rejects invalid names and languages
	for _, bad := range []string{"..", "a/b", "", "bad name"} {
		if err := initProject(dir, bad, "rust", "bytes"); err == nil {
			t.Errorf("accepted bad name %q", bad)
		}
	}
	if err := initProject(dir, "ok", "python", "bytes"); err == nil {
		t.Error("accepted unsupported language")
	}
}

func TestInitStandaloneGuests(t *testing.T) {
	for _, tc := range []struct{ lang, abi, path, required string }{
		{"rust", "bytes", "Cargo.toml", "[workspace]"},
		{"rust", "json", "Cargo.toml", `name = "hello"`},
		{"rust", "json", "Cargo.lock", `name = "hello"`},
		{"rust", "wit", "wit/function.wit", "export add:"},
		{"rust", "wit", "Cargo.lock", `name = "hello"`},
		{"rust", "wit", "src/lib.rs", "impl Guest"},
		{"rust", "json", "build.rs", "schema_for!"},
		{"rust", "json", "src/was.rs", "pub fn trace_id("},
		{"rust", "json", "src/was.rs", "pub fn log("},
		{"cpp", "i32", "main.cpp", "unsigned run(unsigned"},
		{"tinygo", "bytes", "Makefile", "-target=wasm-unknown"},
	} {
		dir := t.TempDir()
		if err := initProject(dir, "hello", tc.lang, tc.abi); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(dir, "hello", tc.path))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), tc.required) {
			t.Errorf("%s: missing %s", tc.lang, tc.required)
		}
	}
}
