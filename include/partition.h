#pragma once

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#define PARTITION_KEY_MAX 1024
#define PARTITION_VALUE_MAX 65536
#define PARTITION_PATH_MAX 512

enum partition_status {
    PART_OK = 0,
    PART_ERR_IO = -1,
    PART_ERR_INVALID = -2,
    PART_ERR_OUT_OF_RANGE = -3, 
    PART_ERR_BUFFER = -4,
    PART_ERR_NO_MEMORY = -5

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

struct partition {
    char topic[TOPIC_NAME_MAX];
    int id;
    char path[PARTITION_PATH_MAX];

    //protected by lock
    pthread_mutex_t lock;
    int fd;
    uint64_t file_size;
    uint64_t next_offset;
    uint64_t* index;
    size_t index_capacity;
};

int partition_open(struct partition *p, const char *dir, const char *topic, int id);
void partition_close(struct partition *p);

int partition_append(struct partition *p, const char *key, uint32_t key_len,
    const char *value, uint32_t value_len, int64_t timestamp_ms, uint64_t *offset);

int partition_read(struct partition *p, uint64_t from_offset, int max_msgs,
    char *buf, size_t buf_size, struct partition_message *out, int *count);

uint64_t partition_next_offset(struct partition *p);