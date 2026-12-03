#define _POSIX_C_SOURCE 200809L
#include "net_util.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#define DEFAULT_HOST "127.0.0.1"
#define DEFAULT_PORT 8080
#define MAX_PRODUCERS 64

//shared by all producers 
static const char *g_topic = NULL;
static const char *g_acks = "1";
static int g_messages = 0;

struct producer_args {
    double *latency;
    int failed;
};

//Same request as mbcli
static int request(unsigned short port, const char *json, char *response, size_t size) {
    int fd = nu_connect(DEFAULT_HOST, port);
    if (fd < 0) {
        return -1;
    }
    int result = 0;
    if (nu_write_all(fd, json, strlen(json)) < 0 || nu_read_line(fd, response, size) < 0) {
        result = -1;
    }
    close(fd);
    return result;
}
//Like now_ms in groups.c, but in microseconds
static double now_us(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec * 1e6 + (double)t.tv_nsec / 1e3;
}

//Use for median
static int compare(const void *a, const void *b) {
    double x = *(const double *)a;
    double y = *(const double *)b;

    if(x > y){

        return 1;

    }
    else if(y > x){

        return -1;
    }
    else{

        return 0;
    }

    
}

//sends g_messages messages and saves how long each one took
static void *producer(void *arg) {

    struct producer_args *args = arg;
    char value[101];
    memset(value, 'x', 100);           
    value[100] = '\0';
    char json[512];
    char response[1024];

    for (int i = 0; i < g_messages; i++) {

        snprintf(json, sizeof json, "{\"op\":\"produce\",\"topic\":\"%s\",\"acks\":\"%s\",\"value\":\"%s\"}\n", g_topic, g_acks, value);

        double t0 = now_us(); //start the timer

        int ok = request(DEFAULT_PORT, json, response, sizeof response);

        // wrong broker, send it again to the leader

        if (ok == 0 && strstr(response, "not leader") != NULL) {
            int leader = 0;
            int partition = 0;
            json_get_int(response, "leader", &leader);
            json_get_int(response, "partition", &partition);
            json[strlen(json) - 2] = '\0';
            size_t len = strlen(json);
            snprintf(json + len, sizeof json - len, ",\"partition\":%d}\n", partition);
            ok = request((unsigned short)(DEFAULT_PORT + leader), json, response, sizeof response);
        }
        args->latency[i] = now_us() - t0; //stop the timer

        if (ok != 0 || strstr(response, "\"status\":\"ok\"") == NULL) {
            args->failed++;
        }
    }
    return NULL;
}

int main(int argc, char *argv[]) {

    if (argc < 3) {
        fprintf(stderr, "usage: mbbench <topic> <messages> [producers] [runs] [acks]\n");
        return EXIT_FAILURE;
    }
    g_topic = argv[1];
    g_messages = atoi(argv[2]);
    int producers = 1;
    int runs = 1;

    if (argc >= 4) {
        producers = atoi(argv[3]);
    }
    if (argc >= 5) {
        runs = atoi(argv[4]);
    }
    if (argc >= 6) {
        g_acks = argv[5];
    }

    if (g_messages < 1 || producers < 1 || producers > MAX_PRODUCERS || runs < 1) {
        fprintf(stderr, "invalid arguments\n");
        return EXIT_FAILURE;
    }

    int total_msgs = g_messages * producers;
    double *latency = malloc(sizeof(double) * (size_t)total_msgs);
    pthread_t threads[MAX_PRODUCERS];
    struct producer_args args[MAX_PRODUCERS];

    printf("run,producers,messages,acks,msgs_per_s,mb_per_s,median_us,p99_us,failed\n");
    for (int run = 1; run <= runs; run++) {

        // start all producers at the same time
        double start = now_us();
        for (int p = 0; p < producers; p++) {
            args[p].latency = latency + (size_t)p * (size_t)g_messages;
            args[p].failed = 0;
            pthread_create(&threads[p], NULL, producer, &args[p]);
        }

        int failed = 0;
        for (int p = 0; p < producers; p++) {
            pthread_join(threads[p], NULL);
            failed += args[p].failed;
        }
        double total = (now_us() - start) / 1e6;

        //qsort sorts all latencies from smallest to largest, to get the median and p99
        qsort(latency, (size_t)total_msgs, sizeof(double), compare);

        //messages sent / total time in seconds
        double message_per_s = total_msgs / total;

        //messages per second * 100 bytes each / 1000000.0
        //1 MB = 1 000 000 bytes
        double mb_per_s = message_per_s*100 / 1000000.0;

        double median = latency[total_msgs/2];
        double p99 = latency[(total_msgs * 99)/ 100];

        printf("%d,%d,%d,%s,%.1f,%.3f,%.1f,%.1f,%d\n", run, producers, total_msgs, g_acks, message_per_s, mb_per_s, median, p99, failed);
        fflush(stdout);
    }

    free(latency);
    return EXIT_SUCCESS;
}