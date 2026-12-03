#pragma once
#include "metadata.h"
#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <dirent.h>
#include <inttypes.h>

#define PARTITION_KEY_MAX 1024
#define PARTITION_VALUE_MAX 65536
#define PARTITION_PATH_MAX 512

#define PARTITION_PATH_MAX 256
#define PARTITION_SEGMENT_DEFAULT_BYTES ((uint64_t) 64 * 1024 * 1024)

enum partition_status {
    PART_OK = 0,
    PART_ERR_IO = -1,
    PART_ERR_INVALID = -2,
    PART_ERR_OUT_OF_RANGE = -3, 
    PART_ERR_BUFFER = -4,
    PART_ERR_NO_MEMORY = -5,
    PART_ERR_TIMEOUT = -6,
    PART_ERR_CLOSED = -7 ,
    PART_ERR_OFFSET_GAP = -8,
    PART_ERR_OFFSET_DELETED = -9,

};

// message returned by partition_read
struct partition_message {
    uint64_t offset;
    int64_t timestamp;
    uint32_t key_len;
    uint32_t value_len;
    const char *key;
    const char *value;
};

struct partition_info {
    uint64_t log_start;
    int leader;
    int replica_count;
    int replicas[MAX_REPLICAS];
    int in_sync[MAX_REPLICAS];
    uint64_t replica_leo[MAX_REPLICAS];
    uint64_t high_watermark;
    uint64_t log_end;
};

struct segment {
    uint64_t base_offset;
    uint64_t count;
    uint64_t size;
    int fd;
    uint64_t *index;
    size_t index_capacity;
};

struct partition {
    char topic[TOPIC_NAME_MAX];
    int id;

    //protected by lock
    pthread_mutex_t lock;
    uint64_t next_offset;
    char dir[PARTITION_PATH_MAX];
    struct segment* segments;
    int segment_count;
    int segment_capacity;
    uint64_t retention_bytes;
    uint64_t segment_bytes;

    uint64_t high_watermark;
    pthread_cond_t hwm_cond;
    int closing;
    int leader;
    int replica_count;
    int replica_broker[MAX_REPLICAS];
    uint64_t replica_leo[MAX_REPLICAS];
    int in_sync[MAX_REPLICAS];
    int64_t last_fetch_ms[MAX_REPLICAS];
};

int partition_open(struct partition *p, const char *dir, const char *topic, int id);
void partition_close(struct partition *p);

int partition_append(struct partition *p, const char *key, uint32_t key_len,
    const char *value, uint32_t value_len, int64_t timestamp_ms, uint64_t *offset);

int partition_read(struct partition *p, uint64_t from_offset, int max_msgs,
    char *buf, size_t buf_size, struct partition_message *out, int *count);

uint64_t partition_next_offset(struct partition *p);
uint64_t partition_high_watermark(struct partition *p);

int partition_set_replicas(struct partition *p, const int *brokers, int count);
int partition_update_replica(struct partition *p, int broker, uint64_t leo);
int partition_wait_hwm(struct partition *p, uint64_t offset, int timeout_ms);
int partition_follower_append(struct partition *p, uint64_t offset, int64_t timestamp_ms,
    const char *key, uint32_t key_len, const char *value, uint32_t value_len);
 
int partition_follower_set_hw(struct partition *p, uint64_t leader_hw);
 
int partition_fetch(struct partition *p, int broker, uint64_t from_offset, int max_msgs,
    char *buf, size_t buf_size, struct partition_message *out, int *count, uint64_t *leader_hw);
 
void partition_set_leader(struct partition *p, int leader);
 
int partition_mark_out_of_sync(struct partition *p, int broker);
 
int partition_check_replicas(struct partition *p, int timeout_ms);
 
void partition_get_info(struct partition *p, struct partition_info *info);
int partition_for_key(const char *key, uint32_t key_len, int num_partitions);
 
int partition_choose(const char *key, uint32_t key_len, int num_partitions);
void partition_begin_close(struct partition *p);

int partition_set_retention(struct partition *p, uint64_t retention_bytes);
uint64_t partition_log_start(struct partition *p);
int partition_follower_reset(struct partition *p, uint64_t start_offset);