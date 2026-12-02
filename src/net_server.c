//
// Created by Sleyter Angulo on 9/17/26.
// Actualizado por Fabricio Arias y Santiago Asuncion
//
#define _POSIX_C_SOURCE 200809L
#include "net_server.h"
#include "net_util.h"
#include "metadata.h"
#include "mpi_cycle.h"
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#include <semaphore.h>
#define LISTEN_BACKLOG 64
#define CONTROLLER_RANK 0

static pthread_t g_accept_thread;
static int g_listen_fd = -1;
static int g_closing = 0;
static pthread_mutex_t g_closing_mutex = PTHREAD_MUTEX_INITIALIZER;

static int active_handlers = 0;
static pthread_mutex_t handlers_mutex = PTHREAD_MUTEX_INITIALIZER;
static sem_t handlers_zero;


static int is_closing(void) {
    pthread_mutex_lock(&g_closing_mutex);
    int closing = g_closing;
    pthread_mutex_unlock(&g_closing_mutex);
    return closing;
}

static void request_shutdown(void) {
    pthread_mutex_lock(&g_closing_mutex);
    g_closing = 1;
    pthread_mutex_unlock(&g_closing_mutex);

    if (g_listen_fd >= 0)
        shutdown(g_listen_fd, SHUT_RDWR);
}

static void handler_enter(void) {
    pthread_mutex_lock(&handlers_mutex);
    active_handlers++;
    pthread_mutex_unlock(&handlers_mutex);
}

static void handler_exit(void) {
    pthread_mutex_lock(&handlers_mutex);
    active_handlers -= 1;
    if (active_handlers == 0 && is_closing()) {
        sem_post(&handlers_zero);
    }
    pthread_mutex_unlock(&handlers_mutex);
}

static void wait_handlers(void) {
    for (;;) {
        pthread_mutex_lock(&handlers_mutex);
        int handlers_count = active_handlers;
        pthread_mutex_unlock(&handlers_mutex);
        if (handlers_count == 0)
            return;
        while (sem_wait(&handlers_zero) != 0 && errno == EINTR) {

        }
    }
}


static int install_signal_handlers(void)
{
    struct sigaction sa;

    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = SIG_IGN;

    if (sigaction(SIGPIPE, &sa, NULL) < 0)
    {
        perror("sigaction");
        return -1;
    }

    return 0;
}

//Builds the JSON list of all topics into response
static void topic_list(char *response, size_t size){

    struct topic_meta topics[MAX_TOPICS];
    int n = list_topics(topics, MAX_TOPICS);

    int written = snprintf(response, size, "{\"status\":\"ok\",\"topics\":[");
    if (written < 0 || (size_t)written >= size) {
        snprintf(response, size, "{\"status\":\"error\",\"msg\":\"response too long\"}\n");
        return;
    }
    size_t used = (size_t)written;

    for (int i = 0; i < n; i++) {

        if (i > 0) {
            written = snprintf(response + used, size - used, ",");
            if (written < 0 || (size_t)written >= size - used) {
                snprintf(response, size, "{\"status\":\"error\",\"msg\":\"response too long\"}\n");
                return;
            }
            used += (size_t)written;
        }

        written = snprintf(response + used, size - used,
                           "{\"name\":\"%s\",\"partitions\":%d,\"replication\":%d}",
                           topics[i].name, topics[i].partitions, topics[i].replication);
        if (written < 0 || (size_t)written >= size - used) {
            snprintf(response, size, "{\"status\":\"error\",\"msg\":\"response too long\"}\n");
            return;
        }
        used += (size_t)written;
    }

    written = snprintf(response + used, size - used, "]}\n");
    if (written < 0 || (size_t)written >= size - used) {
        snprintf(response, size, "{\"status\":\"error\",\"msg\":\"response too long\"}\n");
    }

    

}


//Gets the value of a key from a JSON line, returns 0 if found
static int json_get_string(const char *json, const char *key, char *out, size_t max){

    char pattern[80];
    snprintf(pattern, sizeof pattern, "\"%s\"", key);

    const char* p = strstr(json, pattern);
   
    if(p == NULL){
        return -1;
    }

    p += strlen(pattern);

    while(*p ==' ' ){
        p++;
    }
 
    if(*p != ':'){
        return -1;
    }    

    p++;
    while (*p == ' ') {     
        p++;
    }
    if (*p != '"') {        
        return -1;
    }
    p++;                    
    size_t i = 0;
    while(*p != '"' && *p != '\0'){

        if(*p == '\\'){
            p++;
            if(*p == '\0'){
                return -1;
            }
        }

        if(i < max-1){
            out[i++] = *p;
        }
      p++;

    }
 
     if(*p != '"'){
        return -1;
     }

     out[i] = '\0';
     return 0;

}

//Gets an int value of a key from a JSON line, returns 0 if found
static int json_get_int(const char* json, const char* key, int* out){


     char pattern[80];
    snprintf(pattern, sizeof pattern, "\"%s\"", key);

    const char* p = strstr(json, pattern);
   
    if(p == NULL){
        return -1;
    }

    p += strlen(pattern);

    while(*p ==' ' ){
        p++;
    }
 
    if(*p != ':'){
        return -1;
    }    

    p++;
    while (*p == ' ') {     
        p++;
    }
    char *end = NULL;
    long value = strtol(p, &end, 10);

    if (end == p) {     // no number was found
        return -1;
    }

    *out = (int)value;
    return 0;
    

}

//Asks the controller to create a topic, answers the client in JSON
static void h_topic_create(const char *request, char *response, size_t size) {
    char name[TOPIC_NAME_MAX];
    int partitions = 0;
    int replication = 0;

    if (json_get_string(request, "topic", name, sizeof name) != 0 || json_get_int(request, "partitions", &partitions) != 0 || json_get_int(request, "replication", &replication) != 0) {
        snprintf(response, size, "{\"status\":\"error\",\"msg\":\"missing fields\"}\n");
        return;
    }

    char line[256];
    snprintf(line, sizeof line, "TOPIC CREATE %s %d %d", name, partitions, replication);

    char reply[256];
    int len = mpi_request(CONTROLLER_RANK, MSG_FORWARD, line, (int)strlen(line), reply, (int)sizeof reply - 1);

    if (len < 0) {
        snprintf(response, size, "{\"status\":\"error\",\"msg\":\"controller timeout\"}\n");
        return;
    }
    reply[len] = '\0';

    if (strcmp(reply, "OK") == 0) {
        snprintf(response, size, "{\"status\":\"ok\"}\n");
    } else {
        snprintf(response, size, "{\"status\":\"error\",\"msg\":\"%s\"}\n", reply);
    }
}

//Describes a topic: leader, replicas, hw and log end of each partition
static void h_topic_describe(const char *request, char *response, size_t size){

    char name[TOPIC_NAME_MAX];
    struct topic_meta topic;

    if (json_get_string(request, "topic", name, sizeof name) != 0) {
        snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"missing fields\"}\n");
        return;
    }

    if (find_topic(name, &topic) == 0) {
        snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"topic not found\"}\n");
        return;
    }

    int written = snprintf(response, size, "{\"status\":\"ok\",\"partitions\":[");

    if (written < 0 || (size_t)written >= size) {
        snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"response too long\"}\n");
        return;
    }
    size_t used = (size_t)written;

    for (int p = 0; p < topic.partitions; p++) {

        // replicas
        char replicas[64] = "";
        size_t rused = 0;

        for (int r = 1; r < topic.replication; r++) {

            if (r > 1) {
                int w = snprintf(replicas + rused, sizeof replicas - rused, " ");
                if (w > 0 && (size_t)w < sizeof replicas - rused) {
                    rused += (size_t)w;
                }
            }
            int w = snprintf(replicas + rused, sizeof replicas - rused, "%d", topic.parts[p].brokers[r]);
            if (w > 0 && (size_t)w < sizeof replicas - rused) {
                rused += (size_t)w;
            }
        }

        if (p > 0) {
            written = snprintf(response + used, size - used, ",");
            if (written < 0 || (size_t)written >= size - used) {
                snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"response too long\"}\n");
                return;
            }
            used += (size_t)written;
        }

        // hw TODO, de momento todos en 0
        written = snprintf(response + used, size - used, "{\"partition\":%d,\"leader\":%d,\"replicas\":\"%s\",\"in_sync\":\"%s\",\"hw\":0,\"log_end\":0}", p, topic.parts[p].brokers[0], replicas, replicas);

        if (written < 0 || (size_t)written >= size - used) {
            snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"response too long\"}\n");
            return;
        }

        used += (size_t)written;
    }

    written = snprintf(response + used, size - used, "]}\n");
    if (written < 0 || (size_t)written >= size - used) {
        snprintf(response, size, "{\"status\":\"ERROR\",\"msg\":\"response too long\"}\n");
    }
}

//reads JSON requests line by line and answers each one
static void *handle_connection(void *arg) {
    connection_t *conn = arg;
    char linea[512];
    char response[4096] = {0};
    char op[32];


    while(!is_closing() && nu_read_line(conn->file_descriptor, linea, sizeof linea) >=0){

        if(json_get_string(linea, "op", op, sizeof op) != 0){
          
         snprintf(response, sizeof response, "{\"status\":\"error\",\"msg\":\"invalid json\"}\n");    


        }
        else if(strcmp(op, "send") == 0){
               snprintf(response, sizeof response, "{\"status\":\"ok\",\"msg\":\"received\"}\n");
        }
        else if(strcmp(op, "topic_list") == 0){
              
             topic_list(response, sizeof response);

        }
        else if(strcmp(op, "topic_create") == 0){
            h_topic_create(linea, response, sizeof response);
        }
        else if(strcmp(op, "topic_describe") == 0) {
            h_topic_describe(linea, response, sizeof response); 
        }
        else{

            snprintf(response, sizeof response, "{\"status\":\"error\",\"msg\":\"unknown op\"}\n");
        }

        if(nu_write_all(conn->file_descriptor, response, strlen(response)) < 0){

            break;
        }

    }

    close(conn->file_descriptor);
    free(conn);
    handler_exit();
    return NULL;

}

//waits for clients and starts a thread for each one
static void* accept_loop(void* arg){

   (void)arg;

   unsigned long accepted = 0;

    while (!is_closing()) {

        int client_file_descriptor = accept(g_listen_fd, NULL, NULL);
        if (client_file_descriptor < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        connection_t *conn = malloc(sizeof(connection_t));
        
        if (conn == NULL)
        {
            fprintf(stderr, "out of memory, dropping connection\n");
            close(client_file_descriptor);
            continue;
        }
        
        conn->file_descriptor = client_file_descriptor;
        conn->connection_id = ++accepted;
        handler_enter();
        
        pthread_t thread_id;
        
        int pthread_created = pthread_create(&thread_id, NULL, handle_connection, conn);

        if (pthread_created != 0) {
            fprintf(stderr, "pthread_create failed %s\n", strerror(pthread_created));
            close(client_file_descriptor);
            free(conn);
            --accepted;
            handler_exit();
            continue;
        }
        pthread_created = pthread_detach(thread_id);
        
        if (pthread_created != 0) {
            fprintf(stderr, "pthread_detach failed %s\n", strerror(pthread_created));
        }
    }

    request_shutdown();
   
    return NULL;

}

int net_server_start(unsigned short port){
   
    if(install_signal_handlers() == -1){
        return -1;
    }

    sem_init(&handlers_zero, 0, 0);

    g_listen_fd = nu_listen(port, LISTEN_BACKLOG);

    if(g_listen_fd < 0){
        sem_destroy(&handlers_zero);
        return -1;
    }

     int pthread_created = pthread_create(&g_accept_thread, NULL, accept_loop, NULL);

     if(pthread_created != 0){
        close(g_listen_fd);
        g_listen_fd = -1;  
        sem_destroy(&handlers_zero);
        return -1;
     }


     return 0;


}


void net_server_stop(void){

 request_shutdown();

}

void net_server_wait(void){

 pthread_join(g_accept_thread, NULL);
 close(g_listen_fd);
 g_listen_fd = -1;
 wait_handlers();
 sem_destroy(&handlers_zero);

}
