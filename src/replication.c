#define _POSIX_C_SOURCE 200809L

#include "replication.h"
#include "mpi_cycle.h"
#include "partition_table.h"
#include "outbox.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define FETCH_MAX_MSGS 16 //messages per FETCH
#define IDLE_MS 5 // pause when the leader had nothing new
#define RETRY_MS 100 
#define MONITOR_PERIOD_MS 500
#define REPLICA_TIMEOUT_MS 3000
#define NAP_SLICE_MS 10
#define MAX_FETCHERS MAX_BROKER_PARTITIONS

struct fetch_request {
    char topic[TOPIC_NAME_MAX];
    int32_t partition;
    uint64_t from_offset;
};

struct fetch_header {
    int32_t status;
    int32_t count;
    uint64_t leader_hw;
    uint64_t leader_start;
};

struct fetch_record {
    uint64_t offset;
    int64_t timestamp;
    uint32_t key_len;
    uint32_t value_len;
};

struct fetcher {
    struct partition *part;
    int leader;
    pthread_t thread;
};

static int g_rank = -1;
static atomic_int g_stop = 0;
static atomic_int g_paused = 0;
static atomic_llong g_resumed_at_ms = 0;

static struct fetcher g_fetchers[MAX_FETCHERS];
static int g_fetcher_count = 0;
static pthread_t g_monitor;
static int g_monitor_started = 0;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER; //fetcher table and monitor

static long long now_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (long long) now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static void nap_ms(int ms) {
    while ((ms > 0) && !atomic_load(&g_stop)) {
        int slice = (ms < NAP_SLICE_MS) ? ms : NAP_SLICE_MS;
        struct timespec pause = { 0, (long) slice * 1000000L };
        nanosleep(&pause, NULL);
        ms -= slice;
    }
}

static char g_data[MPI_BODY_MAX];
static char g_out[MPI_BODY_MAX];
static struct partition_message g_msgs[FETCH_MAX_MSGS];

void replication_handle_fetch(int source, int req_id, const char* body, int len) {
    struct fetch_header header = { PART_ERR_INVALID, 0, 0, 0 };
    struct fetch_request request;
    struct partition* part = NULL;

    if (len == (int)sizeof(request)) {
        memcpy(&request, body, sizeof(request));
        request.topic[TOPIC_NAME_MAX - 1] = '\0';
        part = partition_table_find(request.topic, request.partition);
    }

    int count = 0;
    uint64_t hw = 0;
    if (part != NULL) {
        size_t data_capacity = sizeof(g_out) - sizeof(header)
            - FETCH_MAX_MSGS * sizeof(struct fetch_record);
        header.status = partition_fetch(part, source, request.from_offset, FETCH_MAX_MSGS,
        g_data, data_capacity, g_msgs, &count, &hw);
        header.leader_start = partition_log_start(part);
    }

    size_t used = sizeof(header);
    if (header.status == PART_OK) {
        for (int i = 0; i < count; i++) {
            struct fetch_record record = { g_msgs[i].offset, g_msgs[i].timestamp,
                g_msgs[i].key_len, g_msgs[i].value_len };
            memcpy(g_out + used, &record, sizeof(record));
            used += sizeof(record);
            if (record.key_len > 0) {
                memcpy(g_out + used, g_msgs[i].key, record.key_len);
                used += record.key_len;
            }
            if (record.value_len > 0) {
                memcpy(g_out + used, g_msgs[i].value, record.value_len);
                used += record.value_len;
            }
        }
        header.count = count;
        header.leader_hw = hw;
    }
    memcpy(g_out, &header, sizeof(header));
    mpi_cycle_send(source, MSG_REPLY, req_id, g_out, (int) used);
}

static int apply_reply(struct partition* part, const char* reply, int len) {
    struct fetch_header header;

    if (len < (int) sizeof(header)) {
        return PART_ERR_INVALID;
    }
    memcpy(&header, reply, sizeof(header));
    if (header.status == PART_ERR_OFFSET_DELETED) {
        int status = partition_follower_reset(part, header.leader_start);
        return (status == PART_OK) ? 0 : status;   // retries from the new start
    }
    if (header.status != PART_OK) {
        return header.status;
    }

    size_t pos = sizeof(header);
    for (int i = 0; i < header.count; i++) {
        struct fetch_record record;
        if (pos + sizeof(record) > (size_t) len) {
            return PART_ERR_INVALID;
        }
        memcpy(&record, reply + pos, sizeof(record));
        pos += sizeof(record);

        uint64_t data = (uint64_t) record.key_len + record.value_len;
        if (data > (uint64_t) len - pos) {
            return PART_ERR_INVALID;
        }
        int status = partition_follower_append(part, record.offset, record.timestamp,
            reply + pos, record.key_len, reply + pos + record.key_len, record.value_len);
        if (status != PART_OK) {
            return status;
        }
        pos += (size_t)data;
    }
    partition_follower_set_hw(part, header.leader_hw);
    return header.count;
}

static void* fetcher_main(void* arg) {
    struct fetcher* fetcher = arg;
    struct partition* part = fetcher->part;
    char* reply = malloc(MPI_BODY_MAX);
    int last_error = 0;

    if (reply == NULL) {
        return NULL;
    }
    while (!atomic_load(&g_stop)) {
        if (atomic_load(&g_paused)) {
            nap_ms(RETRY_MS);
            continue;
        }

        struct fetch_request request;
        memset(&request, 0, sizeof(request));
        snprintf(request.topic, sizeof(request.topic), "%s", part->topic);
        request.partition = part->id;
        request.from_offset = partition_next_offset(part);

        int n = mpi_request(fetcher->leader, MSG_FETCH, &request, (int) sizeof(request),
            reply, MPI_BODY_MAX);
        int result = (n < 0) ? PART_ERR_TIMEOUT : apply_reply(part, reply, n);
        if (result == PART_ERR_CLOSED) {
            break;
        }
        if (result < 0) {
            if (result != last_error) {
                fprintf(stderr, "replicacion %s-%d: error %d con el lider %d\n",
                        part->topic, part->id, result, fetcher->leader);
                last_error = result;
            }
            nap_ms(RETRY_MS);
        } else {
            last_error = 0;
            if (result == 0) {
                nap_ms(IDLE_MS);
            }
        }
    }
    free(reply);
    return NULL;
}

//Returns 0 if the fetcher is running
static int start_fetcher(struct partition* part, int leader) {
    int status = 0;

    pthread_mutex_lock(&g_lock);
    int exists = 0;
    for (int i = 0; i < g_fetcher_count; i++) {
        if (g_fetchers[i].part == part) {
            exists = 1;
        }
    }
    if (!exists) {
        if (g_fetcher_count == MAX_FETCHERS) {
            status = -1;
        } else {
            struct fetcher* slot = &g_fetchers[g_fetcher_count];
            slot->part = part;
            slot->leader = leader;
            if (pthread_create(&slot->thread, NULL, fetcher_main, slot) != 0) {
                status = -1;
            } else {
                g_fetcher_count++;
            }
        }
    }
    pthread_mutex_unlock(&g_lock);
    return status;
}

static void* monitor_main(void* arg) {
    (void) arg;

    while (!atomic_load(&g_stop)) {
        nap_ms(MONITOR_PERIOD_MS);
        if (atomic_load(&g_stop) || atomic_load(&g_paused)) {
            continue;
        }
        
        if (now_ms() - atomic_load(&g_resumed_at_ms) < REPLICA_TIMEOUT_MS) {
            continue;
        }
        partition_table_check_replicas(REPLICA_TIMEOUT_MS);
    }
    return NULL;
}

struct describe_request {
    char topic[TOPIC_NAME_MAX];
    int32_t partition;
};

struct describe_reply {
    int32_t status;
    int32_t reserved;
    struct partition_info info;
};

void replication_handle_describe(int source, int req_id, const char *body, int len) {
    struct describe_reply reply;
    struct describe_request request;

    memset(&reply, 0, sizeof(reply));
    reply.status = PART_ERR_INVALID;
    if (len == (int) sizeof(request)) {
        memcpy(&request, body, sizeof(request));
        request.topic[TOPIC_NAME_MAX - 1] = '\0';
        struct partition *part = partition_table_find(request.topic, request.partition);
        if (part != NULL) {
            partition_get_info(part, &reply.info);
            reply.status = PART_OK;
        }
    }
    mpi_cycle_send(source, MSG_REPLY, req_id, &reply, (int) sizeof(reply));
}

int replication_describe(int leader, const char *topic, int partition,
                         struct partition_info *info) {
    if (leader == g_rank) { //this broker is the leader
        struct partition *part = partition_table_find(topic, partition);
        if (part == NULL) {
            return PART_ERR_INVALID;
        }
        partition_get_info(part, info);
        return PART_OK;
    }

    struct describe_request request;
    struct describe_reply reply;
    memset(&request, 0, sizeof(request));
    snprintf(request.topic, sizeof(request.topic), "%s", topic);
    request.partition = partition;

    int n = mpi_request(leader, MSG_DESCRIBE, &request, (int) sizeof(request),
                        &reply, (int) sizeof(reply));
    if (n != (int) sizeof(reply)) {
        return PART_ERR_TIMEOUT;
    }
    if (reply.status != PART_OK) {
        return reply.status;
    }
    *info = reply.info;
    return PART_OK;
}

void replication_init(int rank) {
    g_rank = rank;
}

int replication_start_topic(const struct topic_meta* topic) {
    int requested = 0;

    for (int p = 0; p < topic->partitions; p++) {
        for (int r = 1; r < topic->replication; r++) {
            if (topic->parts[p].brokers[r] != g_rank) {
                continue;
            }
            struct partition *part = partition_table_find(topic->name, p);
            if ((part == NULL) || (start_fetcher(part, topic->parts[p].brokers[0]) != 0)) {
                return -1;
            }
            requested++;
            break;
        }
    }
    return requested;
}

int replication_start(void) {
    atomic_store(&g_resumed_at_ms, now_ms());

    pthread_mutex_lock(&g_lock);
    if (!g_monitor_started) {
        if (pthread_create(&g_monitor, NULL, monitor_main, NULL) != 0) {
            pthread_mutex_unlock(&g_lock);
            return -1;
        }
        g_monitor_started = 1;
    }
    pthread_mutex_unlock(&g_lock);

    struct topic_meta topics[MAX_TOPICS];
    int topic_count = list_topics(topics, MAX_TOPICS);
    for (int t = 0; t < topic_count; t++) {
        if (replication_start_topic(&topics[t]) < 0) {
            return -1;
        }
    }
    return 0;
}

void replication_set_paused(int paused) {
    int was_paused = atomic_exchange(&g_paused, paused ? 1 : 0);
    if (was_paused && !paused) {
        atomic_store(&g_resumed_at_ms, now_ms());
    }
}

void replication_request_stop(void) {
    atomic_store(&g_stop, 1);
}

void replication_stop(void) {
    atomic_store(&g_stop, 1);

    pthread_mutex_lock(&g_lock);
    int count = g_fetcher_count;
    int monitor_started = g_monitor_started;
    g_fetcher_count = 0;
    g_monitor_started = 0;
    pthread_mutex_unlock(&g_lock);

    if (monitor_started) {
        pthread_join(g_monitor, NULL);
    }
    for (int i = 0; i < count; i++) {
        pthread_join(g_fetchers[i].thread, NULL);
    }
}