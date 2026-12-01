//** MPI cycle integration test ***

//Test communication between brokers via PING, PONG returns to the original request thread. Test request timeout

//Build: make bin/test_ping
//Run: mpirun -np 3 ./bin/test_ping

#include "mpi_cycle.h"

#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define MSG_UNKNOWN 99

static int g_rank = 0;
static int g_size = 0;
static int g_failures = 0;

static void *send_pings(void *arg) {
    int dest = (g_rank + 1) % g_size;
    char reply[16];

    int len = mpi_request(dest, MSG_PING, "PING", 4, reply, sizeof(reply));
    if ((len == 4) && (memcmp(reply, "PONG", 4) == 0)) {
        printf("broker %d: PONG recibido de %d\n", g_rank, dest);
    } else {
        printf("broker %d: sin PONG de %d\n", g_rank, dest);
        g_failures++;
    }

    len = mpi_request(dest, MSG_UNKNOWN, NULL, 0, reply, sizeof(reply));
    if (len == -1) {
        printf("broker %d: tiempo vencido como se esperaba\n", g_rank);
    } else {
        printf("broker %d: respuesta inesperada para MSG_UNKNOWN \n", g_rank);
        g_failures++;
    }

    sleep(1);
    mpi_cycle_stop();
    return NULL;
}

int main(int argc, char *argv[]) {
    int provided = 0;
    pthread_t thread;

    MPI_Init_thread(&argc, &argv, MPI_THREAD_FUNNELED, &provided);
    if (provided < MPI_THREAD_FUNNELED) {
        fprintf(stderr, "error: MPI_THREAD_FUNNELED no soportado\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    MPI_Comm_rank(MPI_COMM_WORLD, &g_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &g_size);

    mpi_cycle_init();
    pthread_create(&thread, NULL, send_pings, NULL);
    mpi_cycle_run();
    pthread_join(thread, NULL);

    int total = 0;
    MPI_Allreduce(&g_failures, &total, 1, MPI_INT, MPI_SUM, MPI_COMM_WORLD);
    if (g_rank == 0) {
        if (total == 0) {
            printf("OK con %d brokers\n", g_size);
        } else {
            printf("FALLO, %d errores\n", total);
        }
    }

    MPI_Finalize();
    if (total == 0) {
        return 0;
    }
    return 1;
}
