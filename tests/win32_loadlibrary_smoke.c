#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <stdint.h>
#include <stdio.h>

#define SLUICE_EXPECTED_ABI_VERSION 0x00010300u

int wmain(int argc, wchar_t** argv) {
    if (argc < 2) {
        fprintf(stderr, "usage: win32_loadlibrary_smoke <path-to-sluice.dll>\n");
        return 2;
    }

    HMODULE mod = LoadLibraryW(argv[1]);
    if (mod == NULL) {
        fprintf(stderr, "LoadLibraryW failed: %lu\n", (unsigned long)GetLastError());
        return 1;
    }

    typedef uint32_t (*abi_fn_t)(void);
    FARPROC proc = GetProcAddress(mod, "slc_abi_version");
    if (proc == NULL) {
        fprintf(stderr, "GetProcAddress(slc_abi_version) failed: %lu\n",
                (unsigned long)GetLastError());
        (void)FreeLibrary(mod);
        return 1;
    }

    union {
        FARPROC raw;
        abi_fn_t fn;
    } sym;
    sym.raw = proc;

    uint32_t ver = sym.fn();
    if (ver != SLUICE_EXPECTED_ABI_VERSION) {
        fprintf(stderr, "unexpected slc_abi_version: 0x%08x (expected 0x%08x)\n",
                (unsigned)ver, (unsigned)SLUICE_EXPECTED_ABI_VERSION);
        (void)FreeLibrary(mod);
        return 1;
    }

    if (!FreeLibrary(mod)) {
        fprintf(stderr, "FreeLibrary failed: %lu\n", (unsigned long)GetLastError());
        return 1;
    }

    printf("Windows LoadLibraryW smoke passed: abi=0x%08x\n", (unsigned)ver);
    return 0;
}
