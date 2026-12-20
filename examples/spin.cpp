// Exercise the runtime's fuel limit without undefined behaviour.
extern "C" int run(int x) {
    volatile int sink;
    for (;;) sink = x;
}
