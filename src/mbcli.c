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

//Prints the JSON answer with one item per line
static void print_lines(const char *text){

    const char *start = strchr(text, '[');     
    if (start == NULL) {
      const char *msg = strstr(text, "\"msg\":\"");
       if (msg != NULL) {
         msg += 7;                         
         printf("Error: ");
         for (int i = 0; msg[i] != '\0' && msg[i] != '"'; i++) {
            putchar(msg[i]);
         }
         printf("\n");
       } 
       else {
        printf("%s\n", text);
       }
      return;
    }

    start++;                                    

    for (int i = 0; start[i] != '\0' && start[i] != ']'; i++) {
        char c = start[i];
        if (c == ',' && start[i - 1] == '}') {
            printf("\n");                
        } 
        else if (c == ',') {
            printf("  ");               
        } 
        else if (c == '"' || c == '{' || c == '}') {
        } 
        else {
            putchar(c);
        }
    }
    printf("\n");
}


int main(int argc, char *argv[]){

  char response[4096];

    // mbcli topic list
    if (argc >= 3 && strcmp(argv[1], "topic") == 0 && strcmp(argv[2], "list") == 0){

        if (request(DEFAULT_HOST, DEFAULT_PORT, "{\"op\":\"topic_list\"}\n", response, sizeof response) < 0 ) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }
        printf("Topics: \n");
        print_lines(response);
        return EXIT_SUCCESS;
    }

     // mbcli topic create <name> -p P -r R
    if (argc >= 8 && strcmp(argv[1], "topic") == 0 && strcmp(argv[2], "create") == 0  && strcmp(argv[4], "-p") == 0 && strcmp(argv[6], "-r") == 0) {
        char json[256];

        snprintf(json, sizeof json,  "{\"op\":\"topic_create\",\"topic\":\"%s\",\"partitions\":%d,\"replication\":%d}\n", argv[3], atoi(argv[5]), atoi(argv[7]));

        if(request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response) < 0){

            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }

        print_lines(response);
        return EXIT_SUCCESS;
    }

    // mbcli topic describe <name>
    if (argc >= 4 && strcmp(argv[1], "topic") == 0 && strcmp(argv[2], "describe") == 0) {
        char json[256];
        snprintf(json, sizeof json, "{\"op\":\"topic_describe\",\"topic\":\"%s\"}\n", argv[3]);

        if (request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }
        if(strstr(response, "\"status\":\"ok\"") != NULL){
            printf("Topic %s:\n", argv[3]); 
        }
        
        print_lines(response);
        return EXIT_SUCCESS;
    }

    fprintf(stderr, "Usage commands:\n");
    fprintf(stderr, " mbcli topic list\n");
    fprintf(stderr," mbcli topic create <name> -p P -r R\n");
    fprintf(stderr, " mbcli topic describe <name>\n");
    return EXIT_FAILURE;

 return 0;    
}