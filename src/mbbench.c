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

//shared by all consumers
static pthread_mutex_t g_count_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_consumed = 0;          
static int g_expected = 0;          
static int g_producers_done = 0;    // 1 when all producers finished
static char g_group[64];       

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

//same loop as "mbcli consume", but counts instead of printing
static void *consumer(void *arg) {
    (void)arg;
    char json[512];
    char response[16384];
    long long next[64];
    int leader[64];
    for (int p = 0; p < 64; p++) {
        next[p] = -2;
        leader[p] = 0;
    }

    // join the group
    int member = -1;
    snprintf(json, sizeof json, "{\"op\":\"group_join\",\"group\":\"%s\",\"topic\":\"%s\"}\n", g_group, g_topic);

    if (request(DEFAULT_PORT, json, response, sizeof response) < 0 || json_get_int(response, "member", &member) != 0) {
        return NULL;
    }

    int empty_rounds = 0;     
    // 3s with nothing new = stop             
    while (empty_rounds < 60) {             

        pthread_mutex_lock(&g_count_lock);
        int all_arrived = 0;
        if(g_consumed >= g_expected){
            all_arrived = 1;

        }
        int producers_done = g_producers_done;
        pthread_mutex_unlock(&g_count_lock);

        if (all_arrived) {
            break;
        }

        int generation = 0;
        snprintf(json, sizeof json, "{\"op\":\"group_sync\",\"group\":\"%s\",\"member\":%d}\n", g_group, member);

        if (request(DEFAULT_PORT, json, response, sizeof response) < 0) {
            return NULL;
        }

        json_get_int(response, "generation", &generation);

        int mine[64] = {0};
        const char *s = response;

        while ((s = strstr(s, "{\"partition\":")) != NULL) {
            int p = 0;
            int committed = -1;
            json_get_int(s, "partition", &p);
            json_get_int(s, "committed", &committed);
            mine[p] = 1;

            if (next[p] == -2) {
                if (committed >= 0) {
                    next[p] = committed;
                } else {
                    next[p] = -1;  
                }
            }
            s++;
        }

        int got = 0;
        for (int p = 0; p < 64; p++) {
            if (!mine[p]) {
                next[p] = -2;
                continue;
            }

            snprintf(json, sizeof json, "{\"op\":\"consume\",\"topic\":\"%s\",\"partition\":%d,\"offset\":%lld}\n",  g_topic, p, next[p]);
            if (request((unsigned short)(DEFAULT_PORT + leader[p]), json, response, sizeof response) < 0) {
                continue;
            }
            if (strstr(response, "not leader") != NULL) {
                json_get_int(response, "leader", &leader[p]);
                if (request((unsigned short)(DEFAULT_PORT + leader[p]), json, response, sizeof response) < 0) {
                    continue;
                }
            }


            const char *m = response;
            while ((m = strstr(m, "{\"offset\":")) != NULL) {
                got++;
                m++;
            }

            int new_next = 0;

            if (json_get_int(response, "next", &new_next) == 0 && new_next != next[p]) {
                next[p] = new_next;
                snprintf(json, sizeof json, "{\"op\":\"group_commit\",\"group\":\"%s\",\"member\":%d," "\"generation\":%d,\"partition\":%d,\"offset\":%d}\n", g_group, member, generation, p, new_next);
                request(DEFAULT_PORT, json, response, sizeof response);
            }
        }

        pthread_mutex_lock(&g_count_lock);
        g_consumed += got;
        pthread_mutex_unlock(&g_count_lock);

        if (got == 0) {
            if (producers_done) {
                empty_rounds++;
            }
       
            // wait 50 ms
            struct timespec pause = { 0, 50000000 };
            nanosleep(&pause, NULL);
        }
         else {
            empty_rounds = 0;
        }
    }
    return NULL;
}



int main(int argc, char *argv[]) {

    if (argc < 3) {
        fprintf(stderr, "usage: mbbench <topic> <messages> [producers] [runs] [acks] [consumers]\n");
        return EXIT_FAILURE;
    }
    g_topic = argv[1];
    g_messages = atoi(argv[2]);
    int producers = 1;
    int runs = 1;
    int consumers = 0;

    if (argc >= 4) {
        producers = atoi(argv[3]);
    }
    if (argc >= 5) {
        runs = atoi(argv[4]);
    }
    if (argc >= 6) {
        g_acks = argv[5];
    }
    if(argc >= 7){
        consumers = atoi(argv[6]);
    }

    if (g_messages < 1 || producers < 1 || producers > MAX_PRODUCERS || runs < 1 || consumers < 0) {
        fprintf(stderr, "invalid arguments\n");
        return EXIT_FAILURE;
    }

    int total_msgs = g_messages * producers;
    double *latency = malloc(sizeof(double) * (size_t)total_msgs);
    pthread_t threads[MAX_PRODUCERS];
    pthread_t consumer_threads[MAX_PRODUCERS];
    struct producer_args args[MAX_PRODUCERS];

    printf("run, msgs_per_s, mb_per_s, median_us, p99_us, consumed_per_s\n");
    for (int run = 1; run <= runs; run++) {


        // new group every run
        snprintf(g_group, sizeof g_group, "bench%d_%d", (int)getpid(), run);
        g_consumed = 0;
        g_expected = total_msgs;
        g_producers_done = 0;

        for (int i = 0; i < consumers; i++) {
            pthread_create(&consumer_threads[i], NULL, consumer, NULL);
        }
        if (consumers > 0) {
            sleep(1);
        } 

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

        pthread_mutex_lock(&g_count_lock);
        g_producers_done = 1;
        pthread_mutex_unlock(&g_count_lock);

        for (int j = 0; j < consumers; j++) {
            pthread_join(consumer_threads[j], NULL);
        }
        double consume_time = (now_us() - start) / 1e6;
 
        //qsort sorts all latencies from smallest to largest, to get the median and p99
        qsort(latency, (size_t)total_msgs, sizeof(double), compare);

        //messages sent / total time in seconds
        double message_per_s = total_msgs / total;

        //messages per second * 100 bytes each / 1000000
        //1 MB = 1000000 bytes
        double mb_per_s = message_per_s*100 / 1000000.0;

        double median = 0;
        if (total_msgs % 2 == 0) {
            median = (latency[total_msgs / 2 - 1] + latency[total_msgs / 2]) / 2;
        } 
        else {
            median = latency[total_msgs / 2];
        }

        
        double p99 = 0;
        if ((total_msgs * 99) % 100 != 0) {

            int pos = (total_msgs * 99) / 100 + 1;                 
            p99 = latency[pos - 1];                                 
        }
        else{
            int pos = (total_msgs * 99) / 100;
            p99 = (latency[pos - 1] + latency[pos]) / 2;           
        }

        //messages received / time until the last consumer stopped
        double consumed_per_s = 0;
        if (consumers > 0) {
            consumed_per_s = g_consumed / consume_time;
        }

        //Warns if a message failed
        if (failed > 0 || (consumers > 0 && g_consumed != total_msgs)) {
            fprintf(stderr, "warning: %d failed, %d of %d consumed\n", failed, g_consumed, total_msgs);
        }

        printf("%d, %.1f, %.3f, %.1f, %.1f, %.1f\n", run, message_per_s, mb_per_s, median, p99, consumed_per_s);
        fflush(stdout);
    }

    free(latency);
    return EXIT_SUCCESS;
}