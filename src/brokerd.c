#include "mpi_cycle.h"
#include "net_server.h"
#include "controller.h"
#include "partition_table.h"
#include "replication.h"
#include "lifecycle.h"

#include <mpi.h>
#include <stdio.h>
#include <sys/stat.h>

#define BASE_PORT 8080

int main(int argc, char *argv[]) {
    int provided = 0;
    int rank = 0;
    int size = 0;
    char data_dir[64];

    MPI_Init_thread(&argc, &argv, MPI_THREAD_FUNNELED, &provided);
    if (provided < MPI_THREAD_FUNNELED) {
        fprintf(stderr, "ERROR: MPI_THREAD_FUNNELED no soportado\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    unsigned short port = (unsigned short)(BASE_PORT + rank);

    mpi_cycle_init();

    mkdir("data", 0755);
    snprintf(data_dir, sizeof(data_dir), "data/b%d", rank);
    init_controller(rank, size, data_dir);

    partition_table_init(rank, data_dir);
    if (partition_table_open_all() < 0) {
        fprintf(stderr, "ERROR al abrir las particiones en el broker %d\n", rank);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    if (net_server_start(port, rank) != 0) {
        fprintf(stderr, "ERROR al iniciar el server en el proceso %d\n", rank);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    replication_init(rank);
    replication_start();

    if (rank == 0) {
        printf("broker %d de %d listo (controlador) en puerto %d\n", rank, size, port);
    } else {
        printf("broker %d de %d listo en puerto %d\n", rank, size, port);
    }
    fflush(stdout);
    lifecycle_init(rank, size);
    mpi_cycle_run();

    net_server_stop();
    partition_table_begin_close_all();
    replication_stop();
    replication_request_stop();
    net_server_wait();
    partition_table_close_all();

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}