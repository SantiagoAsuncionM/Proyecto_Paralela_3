#define _POSIX_C_SOURCE 200809L

#include "metadata.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <inttypes.h>

static struct topic_meta g_topics[MAX_TOPICS]; //Global topics vector
static int  g_count = 0; //Topics count
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER; //Topix mutex

void init_metadata(void) {
    pthread_mutex_lock(&g_lock);
    g_count = 0;
    pthread_mutex_unlock(&g_lock);
}

void assign_partitions(struct topic_meta *topic, int num_brokers, int first_broker) {
    for (int p = 0; p < topic->partitions; p++) {
        for (int r = 0; r < topic->replication; r++) {
            topic->parts[p].brokers[r] = (first_broker + p + r) % num_brokers;
        }
    }
}


//Return topic index, -1 if not found
static int topic_index(const char *name) {
    for (int i = 0; i < g_count; i++) {
        if (strcmp(g_topics[i].name, name) == 0) {
            return i;
        }
    }

    return -1;
}

int add_topic(const struct topic_meta *topic) {
    int result = 0;

    pthread_mutex_lock(&g_lock);
    if (topic_index(topic->name) >= 0) {
        result = -1;
    } else if (g_count == MAX_TOPICS) {
        result = -2;
    } else {
        g_topics[g_count] = *topic;
        g_count++;
    }
    pthread_mutex_unlock(&g_lock);
    return result;
}

int find_topic(const char *name, struct topic_meta *topic) {
    int found = 0;

    pthread_mutex_lock(&g_lock);
    int index = topic_index(name);
    if (index >= 0) {
        *topic = g_topics[index];
        found = 1;
    }
    pthread_mutex_unlock(&g_lock);
    return found;
}

int list_topics(struct topic_meta *out, int max) {
    pthread_mutex_lock(&g_lock);
    int count = g_count;
    if (count > max) {
        count = max;
    }
    for (int i = 0; i < count; i++) {
        out[i] = g_topics[i];
    }
    pthread_mutex_unlock(&g_lock);
    return count;
}

int topic_to_text(const struct topic_meta *topic, char *line, int max) {
    
    int used_space = snprintf(line, max, "%s %d %d", topic->name, topic->partitions, topic->replication);
    if ((used_space < 0) || (used_space >= max)) {
        return -1;
    }
    //add each partition brokers to line
    for (int p = 0; p < topic->partitions; p++) {
        for (int r = 0; r < topic->replication; r++) {
            int written = snprintf(line + used_space, max - used_space, " %d", topic->parts[p].brokers[r]);
            if ((written < 0) || (written >= (max - used_space))) {
                return -1;
            }
            used_space += written;
        }
    }
    int written = snprintf(line + used_space, max - used_space, " %" PRIu64, topic->retention_bytes);
    if ((written < 0) || (written >= (max - used_space))) {
        return -1;
    }
    used_space += written;
    return used_space;
}

int text_to_topic(const char *line, struct topic_meta *topic) {
    topic->retention_bytes = 0;
    char copy[META_LINE_MAX];
    char *save = NULL;

    if (strlen(line) >= META_LINE_MAX) {
        return -1;
    }
    strcpy(copy, line);
    //Tokenizes text and saves to topic
    char *word = strtok_r(copy, " \n", &save);
    if ((word == NULL) || (strlen(word) >= TOPIC_NAME_MAX)) {
        return -1;
    }
    strcpy(topic->name, word);

    word = strtok_r(NULL, " \n", &save);
    if (word == NULL) {
        return -1;
    }
    topic->partitions = atoi(word);

    word = strtok_r(NULL, " \n", &save);
    if (word == NULL) {
        return -1;
    }
    topic->replication = atoi(word);

    if ((topic->partitions < 1) || (topic->partitions > MAX_PARTITIONS)) {
        return -1;
    }
    if ((topic->replication < 1) || (topic->replication > MAX_REPLICAS)) {
        return -1;
    }

    for (int p = 0; p < topic->partitions; p++) {
        for (int r = 0; r < topic->replication; r++) {
            word = strtok_r(NULL, " \n", &save);
            if (word == NULL) {
                return -1;
            }
            int broker = atoi(word);
            if (broker < 0) {
                return -1;
            }
            topic->parts[p].brokers[r] = broker;
        }
    }
    word = strtok_r(NULL, " \n", &save);
    if (word != NULL) {
        char* end = NULL;
        errno = 0;
        unsigned long long val = strtoull(word, &end, 10);
        if ((errno != 0) || (end == word) || (*end != '\0')) {
            return -1;
        }
        topic->retention_bytes = (uint64_t) val;
    }
    return 0;
}

int save_topics(const char *path) {
    char tmp_path[256];
    char line[META_LINE_MAX];
    int result = 0;

    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", path);
    FILE *file = fopen(tmp_path, "w");
    if (file == NULL) {
        return -1;
    }

    //mutex protects g_topics while reading
    pthread_mutex_lock(&g_lock);
    for (int i = 0; i < g_count; i++) {
        if (topic_to_text(&g_topics[i], line, sizeof(line)) < 0) {
            result = -1;
        } else {
            fprintf(file, "%s\n", line);
        }
    }
    pthread_mutex_unlock(&g_lock);

    if (fclose(file) != 0) {
        result = -1;
    }
    if ((result == 0) &&  (rename(tmp_path, path) != 0)) {
        result = -1;
    }
    return result;
}

int load_topics(const char *path) {
    char line[META_LINE_MAX];
    struct topic_meta topic;
    int loaded = 0;

    FILE *file = fopen(path,"r");
    if (file == NULL) {
        return 0;
    }
    while (fgets(line, sizeof(line), file) != NULL) {
        if ((text_to_topic(line, &topic) == 0) && (add_topic(&topic) == 0)) {
            loaded++;
        }
    }
    fclose(file);
    return loaded;
}