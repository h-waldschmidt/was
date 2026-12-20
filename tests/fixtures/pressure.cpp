// Only run in the resource-limited test worker. Every fresh instance touches
// one byte per 4 KiB in the grown region and verifies the 16 MiB ceiling.
extern "C" int run(int input) {
    constexpr unsigned max_pages = 256;
    const unsigned initial = __builtin_wasm_memory_size(0);
    if (initial >= max_pages ||
        __builtin_wasm_memory_grow(0, max_pages - initial) != initial ||
        __builtin_wasm_memory_grow(0, 1) != static_cast<unsigned>(-1)) {
        return -1;
    }
    for (unsigned offset = initial << 16; offset < (max_pages << 16); offset += 4096) {
        auto* byte = reinterpret_cast<volatile unsigned char*>(offset);
        if (*byte != 0) return -2;
        *byte = 1;
    }
    volatile unsigned count = 0;
    for (unsigned i = 0; i < 1000000; ++i) count = count + 1;
    return count == 1000000 ? input : -3;
}
