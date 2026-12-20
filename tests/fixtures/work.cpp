// Finite CPU work for admission tests. The volatile writes keep the loop
// observable and the small bound keeps fuel use predictable.
extern "C" int run(int input) {
    volatile unsigned value = 0;
    for (unsigned i = 0; i < 50000; ++i) value = value + 1;
    return value == 50000 ? input : -1;
}
