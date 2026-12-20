package main

import (
	"embed"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

//go:embed templates/telemetry/Cargo.* templates/telemetry/build.rs templates/telemetry/input.json templates/telemetry/Makefile templates/telemetry/src/*.rs
//go:embed templates/wit/Cargo.* templates/wit/Makefile templates/wit/input.json templates/wit/src/*.rs templates/wit/wit/*.wit
var typedTemplate embed.FS

func writeTypedTemplate(root, name, abi string) error {
	dir, crate := "templates/telemetry", "telemetry"
	if abi == "wit" {
		dir, crate = "templates/wit", "wit-example"
	}
	return fs.WalkDir(typedTemplate, dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == dir {
			return err
		}
		dest := filepath.Join(root, strings.TrimPrefix(path, dir+"/"))
		if d.IsDir() {
			return os.Mkdir(dest, 0755)
		}
		data, err := typedTemplate.ReadFile(path)
		if err != nil {
			return err
		}
		if d.Name() == "Cargo.toml" || d.Name() == "Cargo.lock" {
			data = []byte(strings.Replace(string(data), `name = "`+crate+`"`, `name = "`+name+`"`, 1))
		}
		return os.WriteFile(dest, data, 0644)
	})
}

var validInitName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,63}$`)

func initProject(dir, name, lang, abi string) error {
	if !validInitName.MatchString(name) {
		return fmt.Errorf("invalid project name %q (use letters, digits, _ or -)", name)
	}
	if lang == "" {
		lang = "rust"
	}
	if abi == "" {
		abi = "bytes"
	}
	if lang != "rust" && lang != "cpp" && lang != "tinygo" {
		return fmt.Errorf("unsupported -lang %q (supported: rust, cpp, tinygo)", lang)
	}
	if abi != "bytes" && abi != "i32" && !(lang == "rust" && (abi == "json" || abi == "wit")) {
		return fmt.Errorf("unsupported -abi %q (supported: bytes, i32, or Rust json and wit)", abi)
	}
	root := filepath.Join(dir, name)
	if err := os.Mkdir(root, 0o755); err != nil {
		return err
	}
	switch lang {
	case "rust":
		if abi == "json" || abi == "wit" {
			return writeTypedTemplate(root, name, abi)
		}
		return writeRustTemplate(root, name, abi)
	case "cpp":
		return writeCPPTemplate(root, name, abi)
	case "tinygo":
		return writeTinyGoTemplate(root, name, abi)
	default:
		return fmt.Errorf("unsupported lang %q", lang)
	}
}

func writeRustTemplate(root, name, abi string) error {
	crate := strings.ReplaceAll(name, "-", "_")
	if err := os.MkdirAll(filepath.Join(root, "src"), 0o755); err != nil {
		return err
	}
	cargoToml := fmt.Sprintf(`[package]
name = %q
version = "0.1.0"
edition = "2024"

[workspace]

[lib]
crate-type = ["cdylib"]

[profile.release]
opt-level = "z"
lto = true
codegen-units = 1
panic = "abort"
`, name)
	var libRS string
	if abi == "i32" {
		libRS = `#![no_std]

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}

#[unsafe(no_mangle)]
pub extern "C" fn run(x: i32) -> i32 {
    x.wrapping_add(1)
}
`
	} else {
		libRS = `#![no_std]

static mut BUF: [u8; 65536] = [0; 65536];

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}

#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    if len > 65536 {
        return core::ptr::null_mut();
    }
    core::ptr::addr_of_mut!(BUF) as *mut u8
}

#[unsafe(no_mangle)]
pub extern "C" fn run_bytes(ptr: *mut u8, len: usize) -> u64 {
    let buf = alloc(len);
    if len == 0 || buf.is_null() || ptr != buf {
        return 0;
    }
    // The host serializes calls per instance. Use the validated buffer's pointer.
    let slice = unsafe { core::slice::from_raw_parts_mut(buf, len) };
    slice.make_ascii_uppercase();
    ((ptr as u64) << 32) | (len as u64)
}

#[unsafe(no_mangle)]
pub extern "C" fn dealloc(_ptr: *mut u8, _len: usize) {}
`
	}
	makefile := fmt.Sprintf(`WASM := target/wasm32-unknown-unknown/release/%s.wasm

.PHONY: build deploy

build:
	cargo build --target wasm32-unknown-unknown --target-dir target --release

deploy: build
	was deploy %s $(WASM)
`, crate, name)
	if err := os.WriteFile(filepath.Join(root, "Cargo.toml"), []byte(cargoToml), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, "src", "lib.rs"), []byte(libRS), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, "Makefile"), []byte(makefile), 0o644)
}

func writeCPPTemplate(root, name, abi string) error {
	var mainCPP string
	if abi == "i32" {
		mainCPP = `extern "C" unsigned run(unsigned x) {
    return x + 1;
}
`
	} else {
		mainCPP = `static unsigned char buf[65536];

extern "C" unsigned char* alloc(unsigned int len) {
    if (len > sizeof(buf)) return nullptr;
    return buf;
}

extern "C" unsigned long long run_bytes(unsigned char* ptr, unsigned int len) {
    if (ptr != buf || len > sizeof(buf)) return 0;
    for (unsigned int i = 0; i < len; ++i) {
        if (ptr[i] >= 'a' && ptr[i] <= 'z') ptr[i] = static_cast<unsigned char>(ptr[i] - 32);
    }
    return (static_cast<unsigned long long>(reinterpret_cast<unsigned int>(ptr)) << 32) |
           static_cast<unsigned long long>(len);
}

extern "C" void dealloc(unsigned char*, unsigned int) {}
`
	}
	exports := "-Wl,--export=alloc -Wl,--export=run_bytes -Wl,--export=dealloc"
	if abi == "i32" {
		exports = "-Wl,--export=run"
	}
	makefile := fmt.Sprintf(`WASM_CXX ?= clang++
WASM := %s.wasm

.PHONY: build deploy clean

build:
	$(WASM_CXX) --target=wasm32 -std=c++23 -O3 -nostdlib -fno-exceptions -fno-rtti -Wl,--no-entry %s -o $(WASM) main.cpp

deploy: build
	was deploy %s $(WASM)

clean:
	rm -f $(WASM)
`, name, exports, name)
	if err := os.WriteFile(filepath.Join(root, "main.cpp"), []byte(mainCPP), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, "Makefile"), []byte(makefile), 0o644)
}

func writeTinyGoTemplate(root, name, abi string) error {
	goMod := fmt.Sprintf("module %s\n\ngo 1.22\n", name)
	var mainGo string
	if abi == "i32" {
		mainGo = `package main

//export run
func run(x int32) int32 {
	return x + 1
}

func main() {}
`
	} else {
		mainGo = `package main

import "unsafe"

var buf [65536]byte

//export alloc
func alloc(n uint32) *byte {
	if n > uint32(len(buf)) {
		return nil
	}
	return &buf[0]
}

//export run_bytes
func run_bytes(ptr *byte, n uint32) uint64 {
	if n == 0 || n > uint32(len(buf)) || ptr != &buf[0] {
		return 0
	}
	s := buf[:n]
	for i := range s {
		if s[i] >= 'a' && s[i] <= 'z' {
			s[i] -= 32
		}
	}
	return (uint64(uintptr(unsafe.Pointer(ptr))) << 32) | uint64(n)
}

//export dealloc
func dealloc(_ *byte, _ uint32) {}

func main() {}
`
	}
	flags := ""
	if abi == "bytes" {
		// The uppercase loop must be able to process the full 64 KiB input.
		flags = "-fuel 3000000 "
	}
	makefile := fmt.Sprintf(`WASM := %s.wasm
WAS ?= was

.PHONY: build deploy clean

build:
	tinygo build -target=wasm-unknown -no-debug -o $(WASM) .

deploy: build
	$(WAS) %sdeploy %s $(WASM)

clean:
	rm -f $(WASM)
`, name, flags, name)
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte(goMod), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(root, "main.go"), []byte(mainGo), 0o644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(root, "Makefile"), []byte(makefile), 0o644)
}
