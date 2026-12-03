#define _POSIX_C_SOURCE 200809L
#include "net_util.h"
#include <errno.h>
#include <stdint.h>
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
          if (strstr(text, "\"status\":\"ok\"") == NULL) {
             printf("Error: ");
         }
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

//Copies text into out, adding \ before quotes and backslashes so the JSON doesn't break
static void json_escape(const char *text, char *out, size_t max) {
    size_t used = 0;
    for (int i = 0; text[i] != '\0' && used + 2 < max; i++) {
        if (text[i] == '"' || text[i] == '\\') {
            out[used++] = '\\';
        }
        out[used++] = text[i];
    }
    out[used] = '\0';
}

//Finds "key":<number> in a JSON answer, returns 0 if found
static int find_int(const char *json, const char *key, int *out) {
    char pattern[64];
    snprintf(pattern, sizeof pattern, "\"%s\":", key);
    const char *p = strstr(json, pattern);
    if (p == NULL) {
        return -1;
    }
    *out = atoi(p + strlen(pattern));
    return 0;
}


int main(int argc, char *argv[]){

  
    char response[4096];
    unsigned short port = DEFAULT_PORT;
    int first = 1;      // where the command starts in argv

    // optional: -b <port> to choose the broker
    if (argc >= 3 && strcmp(argv[1], "-b") == 0) {
        port = (unsigned short)atoi(argv[2]);
        first = 3;
    }
    int words = argc - first;   // words of the command, without mbcli and -b

    // mbcli [-b port] topic list
    if (words >= 2 && strcmp(argv[first], "topic") == 0 && strcmp(argv[first + 1], "list") == 0) {

        if (request(DEFAULT_HOST, port, "{\"op\":\"topic_list\"}\n", response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }
        printf("Topics: \n");
        print_lines(response);
        return EXIT_SUCCESS;
    }

    // mbcli [-b port] topic create <name> -p P -r R [--retention-bytes B]
    if (words >= 7 && strcmp(argv[first], "topic") == 0 && strcmp(argv[first + 1], "create") == 0
        && strcmp(argv[first + 3], "-p") == 0 && strcmp(argv[first + 5], "-r") == 0) {
        char json[320];

        if (words >= 9 && strcmp(argv[first + 7], "--retention-bytes") == 0) {
            unsigned long long ret = strtoull(argv[first + 8], NULL, 10);
            snprintf(json, sizeof json,
                     "{\"op\":\"topic_create\",\"topic\":\"%s\",\"partitions\":%d,\"replication\":%d,\"retention_bytes\":%llu}\n",
                     argv[first + 2], atoi(argv[first + 4]), atoi(argv[first + 6]), ret);
        } else {
            snprintf(json, sizeof json,
                     "{\"op\":\"topic_create\",\"topic\":\"%s\",\"partitions\":%d,\"replication\":%d}\n",
                     argv[first + 2], atoi(argv[first + 4]), atoi(argv[first + 6]));
        }

        if (request(DEFAULT_HOST, port, json, response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }

        print_lines(response);
        return EXIT_SUCCESS;
    }

    // mbcli [-b port] topic describe <name>
    if (words >= 3 && strcmp(argv[first], "topic") == 0 && strcmp(argv[first + 1], "describe") == 0) {
        char json[256];
        snprintf(json, sizeof json, "{\"op\":\"topic_describe\",\"topic\":\"%s\"}\n", argv[first + 2]);

        if (request(DEFAULT_HOST, port, json, response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }
        if (strstr(response, "\"status\":\"ok\"") != NULL) {
            printf("Topic %s:\n", argv[first + 2]);
        }

        print_lines(response);
        return EXIT_SUCCESS;
    }

    // mbcli [-b port] produce <topic> [-k key] [--acks A]
    if (words >= 2 && strcmp(argv[first], "produce") == 0) {
        const char* topic = argv[first + 1];
        const char* key = NULL;
        const char* acks = "1";

        for (int i = first + 2; i < argc; i++) {
            if (strcmp(argv[i], "-k") == 0 && i + 1 < argc) {
                key = argv[++i];
            } else if (strcmp(argv[i], "--acks") == 0 && i + 1 < argc) {
                acks = argv[++i];
            }
        }

        char line[1024];
        char value[2048];
        char json[4096];

        // one message per line until Ctrl-D
        while (fgets(line, sizeof line, stdin) != NULL) {
            line[strcspn(line, "\n")] = '\0';      
            if (line[0] == '\0') {
                continue;                        
            }
            json_escape(line, value, sizeof value);

            if (key != NULL) {
                snprintf(json, sizeof json, "{\"op\":\"produce\",\"topic\":\"%s\",\"key\":\"%s\",\"acks\":\"%s\",\"value\":\"%s\"}\n", topic, key, acks, value);
            } else {
                snprintf(json, sizeof json, "{\"op\":\"produce\",\"topic\":\"%s\",\"acks\":\"%s\",\"value\":\"%s\"}\n", topic, acks, value);
            }

            if (request(DEFAULT_HOST, port, json, response, sizeof response) < 0) {
                fprintf(stderr, "ERROR: could not talk to the broker\n");
                return EXIT_FAILURE;
            }

            
            int leader = 0;
            int chosen = 0;
            if (strstr(response, "not leader") != NULL && find_int(response, "leader", &leader) == 0 && find_int(response, "partition", &chosen) == 0) {
                
                json[strlen(json) - 2] =  '\0';
                size_t len = strlen(json);
                snprintf(json + len, sizeof json - len, ",\"partition\":%d}\n", chosen);
                
                port = (unsigned short)(DEFAULT_PORT + leader);
                if (request(DEFAULT_HOST, port, json, response, sizeof response) < 0) {
                    fprintf(stderr, "ERROR: could not talk to the leader\n");
                    return EXIT_FAILURE;
                }
            }

            int partition = 0;
            int offset = 0;
            if (strstr(response, "\"status\":\"ok\"") != NULL && find_int(response, "partition", &partition) == 0 && find_int(response, "offset", &offset) == 0) {
                if (strcmp(acks, "0") != 0) {      
                    printf("partition %d offset %d\n", partition, offset);
                }
            } else {
                print_lines(response);              
            }
        }
        return EXIT_SUCCESS;
    }

    // mbcli [-b port] shutdown
    if (words >= 1 && strcmp(argv[first], "shutdown") == 0) {
        if (request(DEFAULT_HOST, port, "{\"op\":\"shutdown\"}\n", response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to the broker\n");
            return EXIT_FAILURE;
        }
        print_lines(response);
        return EXIT_SUCCESS;
    }

    // mbcli broker pause <id>   ||   mbcli broker resume <id>
    if (words >= 3 && strcmp(argv[first], "broker") == 0 && (strcmp(argv[first + 1], "pause") == 0 || strcmp(argv[first + 1], "resume") == 0)){

        int id = atoi(argv[first + 2]);
        char json[128];
        snprintf(json, sizeof json, "{\"op\":\"broker_%s\",\"id\":%d}\n", argv[first + 1], id);

        if (request(DEFAULT_HOST, (unsigned short)(DEFAULT_PORT + id), json, response, sizeof response) < 0) {
            fprintf(stderr, "ERROR: could not talk to broker %d\n", id);
            return EXIT_FAILURE;
        }
        print_lines(response);
        return EXIT_SUCCESS;
    }

    fprintf(stderr, "Usage commands:\n");
    fprintf(stderr, " ./mbcli [-b port] topic list\n");
    fprintf(stderr, " ./mbcli [-b port] topic create <name> -p P -r R\n");
    fprintf(stderr, " ./mbcli [-b port] topic describe <name>\n");
    fprintf(stderr, " ./mbcli [-b port] produce <topic> [-k key] [--acks A\n");
    fprintf(stderr, " ./mbcli [-b port] shutdown\n");
    fprintf(stderr, " ./mbcli [-b port] pause\n");
    fprintf(stderr, " ./mbcli [-b port] resume\n");

    return 0;    
}