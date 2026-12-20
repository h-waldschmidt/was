#include <wasm_simd128.h>

// Count set bits in all four bytes of the input.
extern "C" int run(int x) {
    auto counts = wasm_i8x16_popcnt(wasm_i32x4_splat(x));
    auto pairs = wasm_u16x8_extadd_pairwise_u8x16(counts);
    return wasm_i32x4_extract_lane(wasm_u32x4_extadd_pairwise_u16x8(pairs), 0);
}
