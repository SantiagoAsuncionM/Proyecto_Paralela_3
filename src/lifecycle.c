#define _POSIX_C_SOURCE 200809L

#include "lifecycle.h"
#include "mpi_cycle.h"
#include "replication.h"
#include "lifecycle.h"

#include <stdatomic.h>
#include <stddef.h>

static int g_rank = 0;
static int g_size = 1;
static atomic_int g_paused = 0;
static atomic_int g_shutdown = 0;

void lifecycle_init(int rank, int size) {
    g_rank = rank;
    g_size = size;
}

int lifecycle_is_paused(void) {
    return atomic_load(&g_paused);
}

int lifecycle_is_shutting_down(void) {
    return atomic_load(&g_shutdown);
}

static void apply_local(int paused) {
    atomic_store(&g_paused, paused);
    replication_set_paused(paused); //fetchers and leader monitor
}

static int remote_command(int target, int tag, int paused_after) {
    if ((target < 0) || (target >= g_size)) {
        return -1;
    }
    if (target == g_rank) {
        apply_local(paused_after);
        return 0;
    }
    char reply[8];
    return (mpi_request(target, tag, NULL, 0, reply, sizeof(reply)) >= 0) ? 0 : -1;
}

int lifecycle_pause_broker(int target) {
    return remote_command(target, MSG_PAUSE, 1);
}

int lifecycle_resume_broker(int target) {
    return remote_command(target, MSG_RESUME, 0);
}

int lifecycle_shutdown_cluster(void) {
    int status = 0;

    for (int r = 0; r < g_size; r++) {
        if (mpi_send_async(r, MSG_SHUTDOWN, NULL, 0) != 0) {
            status = -1;
        }
    }
    return status;
}

void lifecycle_handle(int source, int req_id, int tag) {
    switch (tag) {
    case MSG_PAUSE:
        mpi_cycle_send(source, MSG_REPLY, req_id, "OK", 2);
        apply_local(1);
        break;
    case MSG_RESUME:
        apply_local(0);
        mpi_cycle_send(source, MSG_REPLY, req_id, "OK", 2);
        break;
    case MSG_SHUTDOWN:
        atomic_store(&g_shutdown, 1);
        replication_request_stop();
        mpi_cycle_stop();
        break;
    default:
        break;
    }
}