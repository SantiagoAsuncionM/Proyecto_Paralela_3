//*** Controller integration test ***

//Test topic related functions in the controller, replication and list/describe functions
//The last MPI process simulates a client, has no broker functions 

//Build: make bin/test_controller
//Run: mpirun -np 4 ./bin/test_controller

#include "controller.h"
#include "metadata.h"
#include "mpi_cycle.h"
#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int g_rank = 0;//broker rank
static int g_size = 0;//cluster size
static int g_client_rank = 3;//process used as client
static int g_errors = 0; //error counter
static char g_meta_path[128];//metadata path 

//Send mpi request and converts reply to valid string
static int request(const char *line, char *reply, int max) {
    int len = mpi_request(0, MSG_FORWARD, line, (int) strlen(line), reply, max - 1);
    if (len < 0) {
        reply[0] = '\0';
        return -1;
    }
    reply[len] = '\0';
    return len;
}

static void client_requests(void) {
    char reply[4096];

    request("TOPIC CREATE orders 3 2", reply, sizeof(reply));
    if (strcmp(reply, "OK") != 0) {
        printf("cliente: ERROR creacion de topico\n");
        g_errors++;
    }

    request("TOPIC CREATE orders 3 2", reply, sizeof(reply));
    if (strncmp(reply, "ERROR: ", 7) != 0) {
        printf("cliente: ERROR topico repetido\n");
        g_errors++;
    }

    request("TOPIC CREATE big 1 4", reply, sizeof(reply));
    if (strncmp(reply, "ERROR: ", 7) != 0) {
        printf("cliente: ERROR replicacion solicitada mayor que numero de brokers\n");
        g_errors++;
    }

    request("TOPIC LIST", reply, sizeof(reply));
    if (strstr(reply, "orders 3 2") == NULL) {
        printf("cliente: ERROR listado de topicos\n");
        g_errors++;
    }

    request("TOPIC DESCRIBE inventado", reply, sizeof(reply));
    if (strncmp(reply, "ERROR: ", 7) != 0) {
        printf("cliente: ERROR solicitud sobre topico inexistente\n");
        g_errors++;
    }
}

static void broker_checks(void) {
    struct topic_meta topic;

    if (find_topic("orders", &topic) != 1) {
        printf("broker %d: ERROR, topico no encontrado\n", g_rank);
        g_errors++;
    } 
    
    //checks round robin partition 2 assignment
    if ((find_topic("orders", &topic) != 0) && ((topic.parts[2].brokers[0] != 2) || (topic.parts[2].brokers[1] != 0))) {
        printf("broker %d: ERROR, la asignacion no coincide\n", g_rank);
        g_errors++;
    }

    if (access(g_meta_path, F_OK) != 0) {
        printf("broker %d: ERROR, no guardo archivo meta.dat\n", g_rank);
        g_errors++;
    }
}

static void *run_test(void *arg) {
    if (g_rank == g_client_rank) {
        client_requests();
    }
    sleep(5);
    if (g_rank != g_client_rank) {
        broker_checks();
    }
    mpi_cycle_stop();
    return NULL;
}

int main(int argc, char *argv[]) {
    int provided = 0;//MPI provided threads
    int total_errors = 0;//number of errors of all process
    char data_dir[64];
    pthread_t thread;

    MPI_Init_thread(&argc, &argv, MPI_THREAD_FUNNELED, &provided);
    if (provided < MPI_THREAD_FUNNELED) {
        fprintf(stderr, "error: MPI_THREAD_FUNNELED no soportado\n");
        MPI_Abort(MPI_COMM_WORLD, 1);
    }
    MPI_Comm_rank(MPI_COMM_WORLD, &g_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &g_size);

    mpi_cycle_init();
    //creates dir for brokers (omit client broker)
    if (g_rank != g_client_rank) {
        mkdir("test_data", 0755);
        snprintf(data_dir, sizeof(data_dir), "test_data/b%d", g_rank);
        snprintf(g_meta_path, sizeof(g_meta_path), "%s/meta.dat", data_dir);
        remove(g_meta_path);
        init_controller(g_rank, g_size - 1, data_dir);
    }

    pthread_create(&thread, NULL, run_test, NULL);
    mpi_cycle_run();
    pthread_join(thread, NULL);

    if (g_rank != g_client_rank) {
        remove(g_meta_path);
        rmdir(data_dir);
    }

    //Sums all errors
    MPI_Allreduce(&g_errors, &total_errors, 1, MPI_INT, MPI_SUM, MPI_COMM_WORLD);
    if (g_rank == 0) {
        rmdir("test_data");
        if (total_errors == 0) {
            printf("OK con %d brokers y 1 cliente\n", g_size - 1);
        } else {
            printf("FALLO, %d errores\n", total_errors);
        }
    }

    MPI_Finalize();
    if (total_errors == 0) {
        return 0;
    }
    return 1;
}
