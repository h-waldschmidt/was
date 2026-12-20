static unsigned char buf[65536];

extern "C" void *alloc(int len) {
    if (len < 0 || len > static_cast<int>(sizeof(buf))) return nullptr;
    return buf;
}

extern "C" unsigned long long run_bytes(unsigned char *ptr, int len) {
    for (int i = 0; i < len; ++i) {
        if (ptr[i] >= 'a' && ptr[i] <= 'z') ptr[i] = static_cast<unsigned char>(ptr[i] - 32);
    }
    return (static_cast<unsigned long long>(reinterpret_cast<unsigned long>(ptr)) << 32) |
           static_cast<unsigned int>(len);
}
