// Expose state left by an earlier call, including a write just before a trap.
extern "C" int run(int input) {
    static volatile int saved;
    const int previous = saved;
    saved = input;
    if (input < 0) __builtin_trap();
    return previous;
}
