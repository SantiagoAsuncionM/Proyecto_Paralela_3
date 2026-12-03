#define _POSIX_C_SOURCE 200809L
#include "net_util.h"
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <time.h>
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
       else if (strstr(text, "\"status\":\"ok\"") != NULL) {
        printf("OK\n");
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

  
    char response[16384];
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

     // mbcli [-b port] consume <topic> -g <group> [--from-beginning]
    if (words >= 4 && strcmp(argv[first], "consume") == 0 && strcmp(argv[first + 2], "-g") == 0){

        const char *topic = argv[first + 1];
        const char *group = argv[first + 3];
        int from_beginning = 0;

        if (words >= 5 && strcmp(argv[first + 4], "--from-beginning") == 0) {
            from_beginning = 1;
        }

        char json[512];
        long long next[64];     
        int leader[64];         

        for (int p = 0; p < 64; p++) {
            next[p] = -2;
            leader[p] = 0;
        }

        // join the group
        int member = -1;
        snprintf(json, sizeof json, "{\"op\":\"group_join\",\"group\":\"%s\",\"topic\":\"%s\"}\n", group, topic);
        if (request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response) < 0
            || find_int(response, "member", &member) != 0) {
            print_lines(response);
            return EXIT_FAILURE;
        }
        printf("joined group %s as member %d\n", group, member);

        while (1) {
            int generation = 0;
            snprintf(json, sizeof json, "{\"op\":\"group_sync\",\"group\":\"%s\",\"member\":%d}\n", group, member);
            if (request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response) < 0) {
                fprintf(stderr, "ERROR: could not talk to the coordinator\n");
                return EXIT_FAILURE;
            }
            find_int(response, "generation", &generation);

            int mine[64] = {0};
            const char *s = response;
            while ((s = strstr(s, "{\"partition\":")) != NULL) {
                int p = 0;
                int committed = -1;
                find_int(s, "partition", &p);
                find_int(s, "committed", &committed);
                mine[p] = 1;
                if (next[p] == -2) {            
                    if (committed >= 0) {
                        next[p] = committed;
                    } else if (from_beginning) {
                        next[p] = 0;
                    } else {
                        next[p] = -1;           
                    }
                }
                s++;
            }

            for (int p = 0; p < 64; p++) {
                if (!mine[p]) {
                    next[p] = -2;              
                    continue;
                }
                snprintf(json, sizeof json, "{\"op\":\"consume\",\"topic\":\"%s\",\"partition\":%d,\"offset\":%lld}\n",
                         topic, p, next[p]);
                if (request(DEFAULT_HOST, (unsigned short)(DEFAULT_PORT + leader[p]), json, response, sizeof response) < 0) {
                    continue;                
                }
                if (strstr(response, "not leader") != NULL) {
                    find_int(response, "leader", &leader[p]);
                    continue;
                }

                const char *m = response;
                while ((m = strstr(m, "{\"offset\":")) != NULL) {
                    int offset = 0;
                    char value[2048] = "";
                    find_int(m, "offset", &offset);
                    json_get_string(m, "value", value, sizeof value);
                    printf("partition %d offset %d: %s\n", p, offset, value);
                    m++;
                }
                fflush(stdout);

                int new_next = 0;
                if (find_int(response, "next", &new_next) == 0 && new_next != next[p]) {
                    next[p] = new_next;
                    snprintf(json, sizeof json, "{\"op\":\"group_commit\",\"group\":\"%s\",\"member\":%d,"
                             "\"generation\":%d,\"partition\":%d,\"offset\":%d}\n", group, member, generation, p, new_next);
                    request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response);
                }
            }
            sleep(1);
        }
    }

    // mbcli group describe <group>
    if (words >= 3 && strcmp(argv[first], "group") == 0 && strcmp(argv[first + 1], "describe") == 0) {
        char json[512];
        char groupinfo[16384];
        char topic[64];

        //ask the coordinator who has each partition
        snprintf(json, sizeof json, "{\"op\":\"group_describe\",\"group\":\"%s\"}\n", argv[first + 2]);
        if (request(DEFAULT_HOST, DEFAULT_PORT, json, groupinfo, sizeof groupinfo) < 0) {
            fprintf(stderr, "ERROR: could not talk to the coordinator\n");
            return EXIT_FAILURE;
        }

        if (json_get_string(groupinfo, "topic", topic, sizeof topic) != 0) {
            print_lines(groupinfo);
            return EXIT_FAILURE;
        }

        //// ask broker 0 the leader of each partition
        int leader[64] = {0};
        snprintf(json, sizeof json, "{\"op\":\"topic_describe\",\"topic\":\"%s\"}\n", topic);
        if (request(DEFAULT_HOST, DEFAULT_PORT, json, response, sizeof response) == 0) {
            const char *s = response;
            while ((s = strstr(s, "{\"partition\":")) != NULL) {
                int p = 0;
                find_int(s, "partition", &p);
                find_int(s, "leader", &leader[p]);
                s++;
            }
        }

        printf("Group %s (topic %s):\n", argv[first + 2], topic);
        printf("%-10s %-8s %-10s %-6s %s\n", "PARTITION", "MEMBER", "COMMITTED", "HW", "LAG");

         //ask each leader its hw and compute the lag
        const char *g = groupinfo;
        while ((g = strstr(g, "{\"partition\":")) != NULL) {
            int p = 0;
            int member = -1;
            int committed = -1;
            find_int(g, "partition", &p);
            find_int(g, "member", &member);
            find_int(g, "committed", &committed);

            int hw = -1;
            snprintf(json, sizeof json, "{\"op\":\"topic_describe\",\"topic\":\"%s\"}\n", topic);
            if (request(DEFAULT_HOST, (unsigned short)(DEFAULT_PORT + leader[p]), json, response, sizeof response) == 0) {
                char pattern[32];
                snprintf(pattern, sizeof pattern, "{\"partition\":%d,", p);
                const char *row = strstr(response, pattern);
                if (row != NULL) {
                    find_int(row, "hw", &hw);
                }
            }

            int done = 0;
            if (committed > 0) {
                done = committed;
            }
            printf("%-10d %-8d %-10d %-6d %d\n", p, member, committed, hw, hw - done);
            g++;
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
    fprintf(stderr, " ./mbcli [-b port] produce <topic> [-k key] [--acks A]\n");
    fprintf(stderr, " ./mbcli [-b port] consume <topic> -g <group> [--from-beginning]\n");
    fprintf(stderr, " ./mbcli group describe <group>\n");
    fprintf(stderr, " ./mbcli [-b port] shutdown\n");
    fprintf(stderr, " ./mbcli pause <id>\n");
    fprintf(stderr, " ./mbcli resume <id>\n");

    return EXIT_FAILURE;    
}