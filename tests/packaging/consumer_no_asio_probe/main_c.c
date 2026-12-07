#include <sluice/sluice_c.h>
#include <stdio.h>

int main(void) {
    if (slc_err_str(SLC_OK) == NULL) {
        return 1;
    }
    printf("consumer_no_asio_c passed\n");
    return 0;
}
