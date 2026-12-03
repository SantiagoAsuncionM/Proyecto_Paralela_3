#define _POSIX_C_SOURCE 200809L

#include "controller.h"
#include "metadata.h"
#include "mpi_cycle.h"
#include "partition_table.h"
#include "replication.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

#define CONTROLLER_RANK 0
#define REQUEST_MAX 256
#define REPLY_MAX 4096
#define PATH_MAX_LEN 256

//Used to handle topic creation, active = 1 if creation in progress
struct topic_creation {
    int active;
    int acks_pending;
    int reply_rank;
    int reply_req_id;
    char topic[TOPIC_NAME_MAX];
};

static int g_rank = 0; //Broker rank
static int g_brokers_count = 0;//number of brokers 
static int g_topics_count = 0;//Number of topics
static char g_path_meta[PATH_MAX_LEN]; //Metadata save path
static struct topic_creation g_creation; //Topic creation

void init_controller(int rank, int brokers_count, const char *data_dir) {
    g_rank = rank;
    g_brokers_count = brokers_count;

    if ((mkdir(data_dir, 0755) != 0) && (errno != EEXIST)) {
        fprintf(stderr, "error: no se pudo crear %s\n", data_dir);
    }
    snprintf(g_path_meta, sizeof(g_path_meta), "%s/meta.dat", data_dir);

    init_metadata();
    g_topics_count = load_topics(g_path_meta);

    g_creation.active = 0;
    g_creation.acks_pending = 0;
    g_creation.reply_rank = 0;
    g_creation.reply_req_id = 0;
    g_creation.topic[0] = '\0';
}

//Send reply to dest broker, to thread waiting for req_id
static void send_reply(int dest, int req_id, const char *text) {
    mpi_cycle_send(dest, MSG_REPLY, req_id, text, (int) strlen(text));
}

//Validate and create topic, defines partitions and replications, calls META_UPDATE
static void create_topic(int source, int req_id, const char *name, int partitions, int replication,
        uint64_t retention) {
    struct topic_meta topic;
    struct topic_meta existing;
    char line[META_LINE_MAX];
    if (g_creation.active) {
        send_reply(source, req_id, "ERROR: creacion en curso");
        return;
    }
    if (strlen(name) >= TOPIC_NAME_MAX) {
        send_reply(source, req_id, "ERROR: nombre muy largo");
        return;
    }
    if (find_topic(name, &existing) == 1) {
        send_reply(source, req_id, "ERROR: topico ya existe");
        return;
    }
    if ((partitions < 1) || (partitions > MAX_PARTITIONS)) {
        send_reply(source, req_id, "ERROR: particiones fuera de rango");
        return;
    }
    if ((replication < 1) || (replication > g_brokers_count) || (replication > MAX_REPLICAS)) {
        send_reply(source, req_id, "ERROR: replicacion fuera de rango");
        return;
    }

    strcpy(topic.name, name);
    topic.partitions = partitions;
    topic.replication = replication;
    topic.retention_bytes = retention;
    assign_partitions(&topic, g_brokers_count, g_topics_count % g_brokers_count);

    if (add_topic(&topic) != 0) {
        send_reply(source, req_id, "ERROR: tabla de topicos llena");
        return;
    }
    partition_table_open_topic(&topic);
    replication_start_topic(&topic);
    g_topics_count++;
    if (save_topics(g_path_meta) != 0) {
        fprintf(stderr, "error: no se pudo guardar  %s\n", g_path_meta);
    }

    if (g_brokers_count == 1) {
        send_reply(source, req_id, "OK");
        return;
    }

    int len = topic_to_text(&topic, line, sizeof(line));

    g_creation.active = 1;
    g_creation.acks_pending = g_brokers_count - 1;
    g_creation.reply_rank = source;
    g_creation.reply_req_id = req_id;

    strcpy(g_creation.topic, name);

    for (int r = 0; r < g_brokers_count; r++) {
        if (r != g_rank) {
            mpi_cycle_send(r, MSG_META_UPDATE, 0, line, len);
        }
    }
}

//saves in reply the topics list, with partition and replication detail
static void reply_topics_list(char *reply, int max) {
    struct topic_meta topics[MAX_TOPICS];
    int count = list_topics(topics, MAX_TOPICS);
    int used = 0;

    if (count == 0) {
        snprintf(reply, max, "OK");
        return;
    }
    for (int i = 0; i < count; i++) {
        used += snprintf(reply + used, max - used, "%s %d %d\n", topics[i].name, topics[i].partitions, topics[i].replication);
    }
}

//saves in reply the name topic description
static void reply_topic_description(const char *name, char *reply, int max) {
    struct topic_meta topic;
    int used = 0;

    if (find_topic(name, &topic) == 0) {
        snprintf(reply, max, "ERROR: topico inexistente");
        return;
    }
    for (int p = 0; p < topic.partitions; p++) {
        used += snprintf(reply + used, max - used, "%d lider=%d replicas=", p, topic.parts[p].brokers[0]);
        for (int r = 1; r < topic.replication; r++) {
            if (r == 1) {
                used += snprintf(reply + used, max - used, "%d", topic.parts[p].brokers[r]);
            } else {
                used += snprintf(reply + used, max - used, ",%d", topic.parts[p].brokers[r]);
            }
        }
        used += snprintf(reply + used, max - used, "\n");
    }
}

enum request_type {
    REQUEST_UNKNOWN,
    REQUEST_CREATE,
    REQUEST_LIST,
    REQUEST_DESCRIBE,
    REQUEST_SHUTDOWN
};

static enum request_type get_request_type(const char *first, const char *second) {
    if ((first != NULL) && (strcmp(first, "TOPIC") == 0) && (second != NULL)) {
        if (strcmp(second, "CREATE") == 0) {
            return REQUEST_CREATE;
        }
        if (strcmp(second, "LIST") == 0) {
            return REQUEST_LIST;
        }
        if (strcmp(second, "DESCRIBE") == 0) {
            return REQUEST_DESCRIBE;
        }
    }
    if ((first != NULL) && (strcmp(first, "SHUTDOWN") == 0)){
        return REQUEST_SHUTDOWN;
    }
    return REQUEST_UNKNOWN;
}

void handle_request(int source, int req_id, const char *line, int len) {
    char copy[REQUEST_MAX];
    char reply[REPLY_MAX];
    char *save = NULL;
    char *name = NULL;
    char *partitions = NULL;
    char *replication = NULL;

    if (len >= REQUEST_MAX) {
        send_reply(source, req_id, "ERROR: peticion muy larga");
        return;
    }
    memcpy(copy, line, len);
    copy[len] = '\0';

    char *first  = strtok_r(copy, " \n", &save);
    char *second = strtok_r(NULL, " \n", &save);

    switch (get_request_type(first,second)) {
        case REQUEST_CREATE: {
            name = strtok_r(NULL, " \n", &save);
            partitions = strtok_r(NULL, " \n", &save);
            replication = strtok_r(NULL, " \n", &save);
            char *ret_tok = strtok_r(NULL, " \n", &save);

            if ((name == NULL) || (partitions == NULL) || (replication == NULL)) {
                send_reply(source, req_id, "ERROR: formato invalido");
            } else {
                uint64_t retention_bytes = 0;
                if (ret_tok != NULL) {
                    retention_bytes = (uint64_t) strtoull(ret_tok, NULL, 10);
                }
                create_topic(source, req_id, name, atoi(partitions), atoi(replication),
                             retention_bytes);
            }
            break;
        }
        case REQUEST_LIST:
            reply_topics_list(reply, sizeof(reply));
            send_reply(source, req_id, reply);
            break;
        case REQUEST_DESCRIBE:
            name = strtok_r(NULL, " \n", &save);
            if (name == NULL) {
                send_reply(source, req_id, "ERROR: formato invalido");
            } else {
                reply_topic_description(name, reply, sizeof(reply));
                send_reply(source, req_id, reply);
            }
            break;
        case REQUEST_SHUTDOWN:
            send_reply(source, req_id, "OK");
            for (int r = 0; r < g_brokers_count; r++) {
                mpi_cycle_send(r, MSG_SHUTDOWN, 0, NULL, 0);
            }
            break;
        default:
            send_reply(source, req_id, "ERROR: comando desconocido");
            break;
    }
}

void meta_update(int source, const char *line, int len) {
    char copy[META_LINE_MAX];
    struct topic_meta topic;

    memcpy(copy, line, len);
    copy[len] = '\0';
    text_to_topic(copy, &topic);

    if (add_topic(&topic) == 0) {
        g_topics_count++;
        if (save_topics(g_path_meta) != 0) {
            fprintf(stderr, "error: no se pudo guardar %s\n", g_path_meta);
        }
        partition_table_open_topic(&topic);
        replication_start_topic(&topic);
    }

    mpi_cycle_send(source, MSG_META_ACK, 0, NULL, 0);
}

void meta_ack(void) {
    g_creation.acks_pending--;
    if (g_creation.acks_pending == 0) {
        send_reply(g_creation.reply_rank, g_creation.reply_req_id, "OK");
        g_creation.active = 0;
    }
}