#include <sluice/ipc/ipc_c.h>

#include <stdio.h>

int main(void) {
    const uint32_t ver = slc_ipc_abi_version();
    if (ver != SLC_IPC_ABI_VERSION_1_0) {
        return 1;
    }
    const uint64_t req = slc_ipc_required_bytes(64u);
    if (req != 320u) {
        return 2;
    }
    printf("fetchcontent_ipc_c_smoke passed (ipc_abi=0x%08x, req=%llu)\n",
           ver, (unsigned long long)req);
    return 0;
}
