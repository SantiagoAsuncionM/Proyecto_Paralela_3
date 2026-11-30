#include "mpi_cycle.h"
#include "net_server.h"

#include <mpi.h>
#include <stdio.h>
#define BASE_PORT 8080

int main(int argc, char *argv[]) {
    int provided = 0;
    int rank = 0;
    int size = 0;

    MPI_Init_thread(&argc, &argv, MPI_THREAD_FUNNELED, &provided);
    if (provided < MPI_THREAD_FUNNELED) {
        fprintf(stderr, "error: MPI_THREAD_FUNNELED no soportado\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    unsigned short port = (unsigned short)(BASE_PORT + rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    mpi_cycle_init();

    if(net_server_start(port) != 0){
      
       fprintf(stderr, "ERROR al iniciar el server en el proceso %d \n", rank);
       MPI_Abort(MPI_COMM_WORLD, 1);

    }

    if (rank == 0) {
        printf("broker %d de %d listo (controlador) en puerto %d\n", rank, size, port);
    } else {
        printf("broker %d de %d listo en puerto %d\n", rank, size, port);
    }
    fflush(stdout);

    mpi_cycle_run();
    net_server_stop();
    net_server_wait();

    MPI_Barrier(MPI_COMM_WORLD);
    MPI_Finalize();
    return 0;
}
