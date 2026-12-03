#define _POSIX_C_SOURCE 200809L

#include "partition.h"

#include <errno.h>
#include <stdatomic.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define INDEX_INITIAL_CAPACITY 1024

struct record_header {
    uint64_t offset;
    int64_t timestamp;
    uint32_t key_len;
    uint32_t value_len;
};

#define HEADER_SIZE ((ssize_t) sizeof(struct record_header))

#ifdef SIN_PROTECCION
#define APPEND_LOCK(p) ((void)0)    
#define APPEND_UNLOCK(p) ((void)0)
#else
#define APPEND_LOCK(p) pthread_mutex_lock(&(p)->lock)
#define APPEND_UNLOCK(p) pthread_mutex_unlock(&(p)->lock)
#endif

static int64_t now_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    return (int64_t) now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static int index_reserve(struct partition *p) {
    if (p->next_offset < p->index_capacity) {
        return PART_OK;
    }
    size_t capacity = (p->index_capacity == 0) ? INDEX_INITIAL_CAPACITY
                                               : p->index_capacity * 2;
    uint64_t *bigger = realloc(p->index, capacity * sizeof(uint64_t));
    if (bigger == NULL) {
        return PART_ERR_NO_MEMORY;
    }
    p->index = bigger;
    p->index_capacity = capacity;
    return PART_OK;
}

static void recompute_hwm_locked(struct partition *p) {
    uint64_t min = p->next_offset;

    for (int i = 0; i < p->replica_count; i++) {
        if (p->in_sync[i] && (p->replica_leo[i] < min)) {
            min = p->replica_leo[i];
        }
    }
    if (min > p->high_watermark) {
        p->high_watermark = min;
        pthread_cond_broadcast(&p->hwm_cond);
    }
}

static int recover(struct partition *p) {
    off_t file_end = lseek(p->fd, 0, SEEK_END);
    if (file_end < 0) {
        return PART_ERR_IO;
    }

    uint64_t pos = 0;
    struct record_header header;
    while (pread(p->fd, &header, sizeof(header), (off_t) pos) == HEADER_SIZE) {
        if ((header.key_len > PARTITION_KEY_MAX) || (header.value_len > PARTITION_VALUE_MAX)
            || (header.offset != p->next_offset)) {
            break;
        }
        uint64_t end = pos + sizeof(header) + header.key_len + header.value_len;
        if (end > (uint64_t) file_end) {
            break;
        }
        if (index_reserve(p) != PART_OK) {
            return PART_ERR_NO_MEMORY;
        }
        p->index[p->next_offset] = pos;
        p->next_offset++;
        pos = end;
    }

    if ((pos < (uint64_t) file_end) && (ftruncate(p->fd, (off_t) pos) != 0)) {
        return PART_ERR_IO;
    }
    p->file_size = pos;
    return PART_OK;
}

int partition_open(struct partition* p, const char* dir, const char* topic, int id) {
    if ((p == NULL) || (dir == NULL) || (topic == NULL) || (id < 0)
        || (strlen(topic) >= TOPIC_NAME_MAX)) {
        return PART_ERR_INVALID;
    }

    memset(p, 0, sizeof(*p));
    strcpy(p->topic, topic);
    p->id = id;
    p->fd = -1;
    p->leader = -1;

    int written = snprintf(p->path, sizeof(p->path), "%s/%s-%d.log", dir, topic, id);
    if ((written < 0) || ((size_t) written >= sizeof(p->path))) {
        return PART_ERR_INVALID;
    }
    if ((mkdir(dir, 0755) != 0) && (errno != EEXIST)) {
        return PART_ERR_IO;
    }
    p->fd = open(p->path, O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (p->fd < 0) {
        return PART_ERR_IO;
    }
    pthread_mutex_init(&p->lock, NULL);
    pthread_cond_init(&p->hwm_cond, NULL);

    int status = recover(p);
    if (status == PART_OK) {
        p->high_watermark = p->next_offset;
    } else {
        close(p->fd);
        p->fd = -1;
        free(p->index);
        p->index = NULL;
        pthread_cond_destroy(&p->hwm_cond);
        pthread_mutex_destroy(&p->lock);
    }
    return status;
}

void partition_close(struct partition *p) {
    if ((p == NULL) || (p->fd < 0)) {
        return;
    }
    pthread_mutex_lock(&p->lock);
    p->closing = 1;
    pthread_cond_broadcast(&p->hwm_cond);
    fsync(p->fd);
    close(p->fd);
    p->fd = -1;
    free(p->index);
    p->index = NULL;
    p->index_capacity = 0;
    pthread_mutex_unlock(&p->lock);
    pthread_cond_destroy(&p->hwm_cond);
    pthread_mutex_destroy(&p->lock);
}

static int append_record(struct partition *p, const char *key, uint32_t key_len,
    const char *value, uint32_t value_len, int64_t timestamp_ms, const uint64_t *expected, uint64_t *offset) {
    if ((p == NULL) || (offset == NULL) || (key_len > PARTITION_KEY_MAX)
        || (value_len > PARTITION_VALUE_MAX) || ((key_len > 0) && (key == NULL))
        || ((value_len > 0) && (value == NULL))) {
        return PART_ERR_INVALID;
    }

    size_t total = sizeof(struct record_header) + key_len + value_len;
    char *record = malloc(total);
    if (record == NULL) {
        return PART_ERR_NO_MEMORY;
    }
    struct record_header header = { 
        0,
        (timestamp_ms < 0) ? now_ms() : timestamp_ms, key_len, value_len
    };
    memcpy(record, &header, sizeof(header));
    if (key_len > 0) {
        memcpy(record + sizeof(header), key, key_len);
    }
    if (value_len > 0) {
        memcpy(record + sizeof(header) + key_len, value, value_len);
    }

    int status;
    APPEND_LOCK(p);
    status = p->closing ? PART_ERR_CLOSED : index_reserve(p);
    if ((status == PART_OK) && (expected != NULL) && (*expected != p->next_offset)) {
        status = PART_ERR_OFFSET_GAP;
    }
    if (status == PART_OK) {
        uint64_t assigned = p->next_offset;
        memcpy(record, &assigned, sizeof(assigned)); //offset is the first field

        if (pwrite(p->fd, record, total, (off_t) p->file_size) != (ssize_t) total) {
            int ignored = ftruncate(p->fd, (off_t) p->file_size); //drop a partial write
            (void) ignored;
            status = PART_ERR_IO;
        } else {
            p->index[assigned] = p->file_size;
            p->file_size += total;
            p->next_offset = assigned + 1;
            if (expected == NULL) {
                recompute_hwm_locked(p);
            }
            *offset = assigned;
        }
    }
    APPEND_UNLOCK(p);
    free(record);
    return status;
}

int partition_append(struct partition *p, const char *key, uint32_t key_len,
    const char *value, uint32_t value_len, int64_t timestamp_ms, uint64_t *offset) {
    return append_record(p, key, key_len, value, value_len, timestamp_ms, NULL, offset);
}

int partition_follower_append(struct partition *p, uint64_t offset, int64_t timestamp_ms,
    const char *key, uint32_t key_len, const char *value, uint32_t value_len) {
    uint64_t assigned = 0;
    return append_record(p, key, key_len, value, value_len, timestamp_ms, &offset,
&assigned);
}

int partition_follower_set_hw(struct partition *p, uint64_t leader_hw) {
    if (p == NULL) {
        return PART_ERR_INVALID;
    }

    pthread_mutex_lock(&p->lock);
    uint64_t hw = (leader_hw < p->next_offset) ? leader_hw : p->next_offset;
    if (hw > p->high_watermark) {
        p->high_watermark = hw;
        pthread_cond_broadcast(&p->hwm_cond);
    }

    pthread_mutex_unlock(&p->lock);
    return PART_OK;
}

static int read_messages(struct partition *p, uint64_t from_offset, int max_msgs, char *buf, 
    size_t buf_size, struct partition_message *out, int *count, int up_to_hwm, uint64_t *hwm_out) {
    
        if ((p == NULL) || (buf == NULL) || (out == NULL) || (count == NULL)
        || (max_msgs <= 0)) {
        return PART_ERR_INVALID;
    }
    *count = 0;

    int status = PART_OK;
    int n = 0;
    size_t used = 0;

    pthread_mutex_lock(&p->lock);
    uint64_t limit = up_to_hwm ? p->high_watermark : p->next_offset;
    if (hwm_out != NULL) {
        *hwm_out = p->high_watermark;
    }
    if (from_offset > limit) {
        status = PART_ERR_OUT_OF_RANGE;
    }
    for (uint64_t off = from_offset;
         (status == PART_OK) && (off < limit) && (n < max_msgs); off++) {
        uint64_t pos = p->index[off];
        struct record_header header;
        if (pread(p->fd, &header, sizeof(header), (off_t) pos) != HEADER_SIZE) {
            status = PART_ERR_IO;
            break;
        }
        size_t need = (size_t) header.key_len + header.value_len;
        if (used + need > buf_size) {
            if (n == 0) {
                status = PART_ERR_BUFFER;
            }
            break;
        }
        if ((need > 0)
            && (pread(p->fd, buf + used, need, (off_t) (pos + sizeof(header)))
                != (ssize_t) need)) {
            status = PART_ERR_IO;
            break;
        }
        out[n].offset = header.offset;
        out[n].timestamp = header.timestamp;
        out[n].key_len = header.key_len;
        out[n].value_len = header.value_len;
        out[n].key = (header.key_len > 0) ? buf + used : NULL;
        out[n].value = buf + used + header.key_len;
        used += need;
        n++;
    }
    pthread_mutex_unlock(&p->lock);

    if (status == PART_OK) {
        *count = n;
    }
    return status;
}

int partition_read(struct partition *p, uint64_t from_offset, int max_msgs,
    char *buf, size_t buf_size, struct partition_message *out, int *count) {
    return read_messages(p, from_offset, max_msgs, buf, buf_size, out, count, 1, NULL);
}

int partition_fetch(struct partition *p, int broker, uint64_t from_offset, int max_msgs,
    char *buf, size_t buf_size, struct partition_message *out, int *count, uint64_t *leader_hw) {
    if ((p == NULL) || (leader_hw == NULL)) {
        return PART_ERR_INVALID;
    }

    int status = partition_update_replica(p, broker, from_offset);
    if (status != PART_OK) {
        return status;
    }
    return read_messages(p, from_offset, max_msgs, buf, buf_size, out, count, 0, leader_hw);
}

uint64_t partition_next_offset(struct partition *p) {
    pthread_mutex_lock(&p->lock);
    uint64_t next = p->next_offset;
    pthread_mutex_unlock(&p->lock);
    return next;
}

uint64_t partition_high_watermark(struct partition* p) {
    pthread_mutex_lock(&p->lock);
    uint64_t hwm = p->high_watermark;
    pthread_mutex_unlock(&p->lock);
    return hwm;
}

int partition_set_replicas(struct partition* p, const int* brokers, int count) {
    if ((p == NULL) || (count < 0) || (count > MAX_REPLICAS)
        || ((count > 0) && (brokers == NULL))) {
        return PART_ERR_INVALID;
    }
    pthread_mutex_lock(&p->lock);
    p->replica_count = count;
    for (int i = 0; i < count; i++) {
        p->replica_broker[i] = brokers[i];
        p->replica_leo[i] = 0;
        p->in_sync[i] = 1;
        p->last_fetch_ms[i] = now_ms();
    }
    pthread_mutex_unlock(&p->lock);
    return PART_OK;
}

int partition_update_replica(struct partition* p, int broker, uint64_t leo) {
    if (p == NULL) {
        return PART_ERR_INVALID;
    }
    int status = PART_ERR_INVALID;

    pthread_mutex_lock(&p->lock);
    for (int i = 0; i < p->replica_count; i++) {
        if (p->replica_broker[i] == broker) {
            if (leo > p->next_offset) {
                leo = p->next_offset;
            }
            if (leo > p->replica_leo[i]) {
                p->replica_leo[i] = leo;
            }
            p->last_fetch_ms[i] = now_ms();
            // removed follower rejoins only after it caught up with the high watermark
            if (!p->in_sync[i] && (p->replica_leo[i] >= p->high_watermark)) {
                p->in_sync[i] = 1;
            }
            recompute_hwm_locked(p);
            status = PART_OK;
            break;
        }
    }
    pthread_mutex_unlock(&p->lock);
    return status;
}

int partition_wait_hwm(struct partition *p, uint64_t offset, int timeout_ms) {
    if (p == NULL) {
        return PART_ERR_INVALID;
    }
    struct timespec deadline = { 0, 0 };
    if (timeout_ms >= 0) {
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += timeout_ms / 1000;
        deadline.tv_nsec += (long) (timeout_ms % 1000) * 1000000L;
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
    }

    pthread_mutex_lock(&p->lock);
    while ((p->high_watermark <= offset) && !p->closing) {
        if (timeout_ms < 0) {
            pthread_cond_wait(&p->hwm_cond, &p->lock);
        } else if (pthread_cond_timedwait(&p->hwm_cond, &p->lock, &deadline) == ETIMEDOUT) {
            break;
        }
    }
    int status = PART_ERR_TIMEOUT;
    if (p->high_watermark > offset) {
        status = PART_OK;
    } else if (p->closing) {
        status = PART_ERR_CLOSED;
    }
    pthread_mutex_unlock(&p->lock);
    return status;
}

void partition_begin_close(struct partition *p) {
    if (p == NULL) {
        return;
    }
    pthread_mutex_lock(&p->lock);
    p->closing = 1;
    pthread_cond_broadcast(&p->hwm_cond);
    pthread_mutex_unlock(&p->lock);
}

void partition_set_leader(struct partition* p, int leader) {
    pthread_mutex_lock(&p->lock);
    p->leader = leader;
    pthread_mutex_unlock(&p->lock);
}

int partition_mark_out_of_sync(struct partition* p, int broker) {
    if (p == NULL) {
        return PART_ERR_INVALID;
    }
    int status = PART_ERR_INVALID;

    pthread_mutex_lock(&p->lock);
    for (int i = 0; i < p->replica_count; i++) {
        if (p->replica_broker[i] == broker) {
            p->in_sync[i] = 0;
            recompute_hwm_locked(p);
            status = PART_OK;
            break;
        }
    }
    pthread_mutex_unlock(&p->lock);
    return status;
}

int partition_check_replicas(struct partition* p, int timeout_ms) {
    if ((p == NULL) || (timeout_ms < 0)) {
        return PART_ERR_INVALID;
    }
    int removed = 0;

    pthread_mutex_lock(&p->lock);
    int64_t now = now_ms();
    for (int i = 0; i < p->replica_count; i++) {
        if (p->in_sync[i] && (now - p->last_fetch_ms[i] > timeout_ms)) {
            p->in_sync[i] = 0;
            removed++;
        }
    }
    if (removed > 0) {
        recompute_hwm_locked(p);
    }
    pthread_mutex_unlock(&p->lock);
    return removed;
}

void partition_get_info(struct partition *p, struct partition_info *info) {
    pthread_mutex_lock(&p->lock);
    info->leader = p->leader;
    info->replica_count = p->replica_count;
    for (int i = 0; i < p->replica_count; i++) {
        info->replicas[i] = p->replica_broker[i];
        info->in_sync[i] = p->in_sync[i];
        info->replica_leo[i] = p->replica_leo[i];
    }
    info->high_watermark = p->high_watermark;
    info->log_end = p->next_offset;
    pthread_mutex_unlock(&p->lock);
}

int partition_for_key(const char* key, uint32_t key_len, int num_partitions) {
    if ((key == NULL) || (key_len == 0) || (num_partitions < 1)) {
        return -1;
    }
    uint32_t hash = 2166136261u;
    for (uint32_t i = 0; i < key_len; i++) {
        hash ^= (unsigned char) key[i];
        hash *= 16777619u;
    }
    return (int) (hash % (uint32_t) num_partitions);
}

static atomic_uint g_round_robin = 0;

int partition_choose(const char* key, uint32_t key_len, int num_partitions) {
    if (num_partitions < 1) {
        return -1;
    }
    if ((key != NULL) && (key_len > 0)) {
        return partition_for_key(key, key_len, num_partitions);
    }
    return (int) (atomic_fetch_add(&g_round_robin, 1u) % (unsigned) num_partitions);
}