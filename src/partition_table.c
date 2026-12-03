#define _POSIX_C_SOURCE 200809L

#include "partition_table.h"

#include <pthread.h>
#include <stdio.h>
#include <string.h>

static struct partition g_parts[MAX_BROKER_PARTITIONS]; // opened partitions
static int g_count = 0;
static int g_rank = -1; // current broker
static char g_dir[128]; // directory of the logs
static pthread_mutex_t g_table_lock = PTHREAD_MUTEX_INITIALIZER;

static struct partition *find_locked(const char *topic, int id) {
    for (int i = 0; i < g_count; i++) {
        if ((g_parts[i].id == id) && (strcmp(g_parts[i].topic, topic) == 0)) {
            return &g_parts[i];
        }
    }
    return NULL;
}

void partition_table_init(int rank, const char *data_dir) {
    pthread_mutex_lock(&g_table_lock);
    g_rank = rank;
    snprintf(g_dir, sizeof(g_dir), "%s", data_dir);
    pthread_mutex_unlock(&g_table_lock);
}

struct partition *partition_table_open(const char *topic, int id) {
    struct partition *result = NULL;

    pthread_mutex_lock(&g_table_lock);
    result = find_locked(topic, id);
    if ((result == NULL) && (g_count < MAX_BROKER_PARTITIONS)) {
        if (partition_open(&g_parts[g_count], g_dir, topic, id) == PART_OK) {
            result = &g_parts[g_count];
            g_count++;
        }
    }
    pthread_mutex_unlock(&g_table_lock);
    return result;
}

struct partition *partition_table_find(const char *topic, int id) {
    pthread_mutex_lock(&g_table_lock);
    struct partition *result = find_locked(topic, id);
    pthread_mutex_unlock(&g_table_lock);
    return result;
}

int partition_table_open_topic(const struct topic_meta *topic) {
    int held = 0;

    for (int p = 0; p < topic->partitions; p++) {
        for (int r = 0; r < topic->replication; r++) {
            if (topic->parts[p].brokers[r] != g_rank) {
                continue;
            }
            held++;
            struct partition *part = partition_table_find(topic->name, p);
            if (part == NULL) {
                part = partition_table_open(topic->name, p);
                if (part == NULL) {
                    return -1;
                }
            }
            partition_set_retention(part, topic->retention_bytes);
            partition_set_leader(part, topic->parts[p].brokers[0]);
            if (topic->parts[p].brokers[0] == g_rank) { //leader: track followers
                partition_set_replicas(part, &topic->parts[p].brokers[1],
                                       topic->replication - 1);
            }
            break;
        }
    }
    return held;
}

int partition_table_open_all(void) {
    struct topic_meta topics[MAX_TOPICS];
    int topic_count = list_topics(topics, MAX_TOPICS);
    int held = 0;

    for (int t = 0; t < topic_count; t++) {
        int n = partition_table_open_topic(&topics[t]);
        if (n < 0) {
            return -1;
        }
        held += n;
    }
    return held;
}

int partition_table_check_replicas(int timeout_ms) {
    int removed = 0;

    pthread_mutex_lock(&g_table_lock);
    for (int i = 0; i < g_count; i++) {
        int n = partition_check_replicas(&g_parts[i], timeout_ms); //0 if not a leader
        if (n > 0) {
            removed += n;
        }
    }
    pthread_mutex_unlock(&g_table_lock);
    return removed;
}

void partition_table_begin_close_all(void) {
    pthread_mutex_lock(&g_table_lock);
    for (int i = 0; i < g_count; i++) {
        partition_begin_close(&g_parts[i]);
    }
    pthread_mutex_unlock(&g_table_lock);
}

void partition_table_close_all(void) {
    pthread_mutex_lock(&g_table_lock);
    for (int i = 0; i < g_count; i++) {
        partition_begin_close(&g_parts[i]);
        partition_close(&g_parts[i]);
    }
    g_count = 0;
    pthread_mutex_unlock(&g_table_lock);
}