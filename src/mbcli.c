#define _POSIX_C_SOURCE 200809L
#include "net_util.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#define DEFAULT_HOST "127.0.0.1"
#define DEFAULT_PORT 8080

//Sends one JSON request to the broker and reads the answer
static int request(const char *host, unsigned short port, const char *json, char *response, size_t size) {

    int fd = nu_connect(host, port);
    if (fd < 0) {
        return -1;
    }
    if (nu_write_all(fd, json, strlen(json)) < 0 || nu_read_line(fd, response, size) < 0) {
        close(fd);
        return -1;
    }
    close(fd);
    return 0;
}

int main(int argc, char *argv[]){

  char response[4096];

    // ./mbcli topic list
    if (argc >= 3 && strcmp(argv[1], "topic") == 0 && strcmp(argv[2], "list") == 0) {

        if (request(DEFAULT_HOST, DEFAULT_PORT, "{\"op\":\"topic_list\"}\n",  response, sizeof response) < 0) {

            fprintf(stderr, "ERROR en la conexion con el broker\n");
            return EXIT_FAILURE;
        }

        printf("%s\n", response);
        return EXIT_SUCCESS;
    }

    fprintf(stderr, "comando: mbcli topic list\n");
    return EXIT_FAILURE;



 return 0;    
}