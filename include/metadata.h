#pragma once
#include <dirent.h> 
#include <inttypes.h>

#define MAX_TOPICS 32
#define MAX_PARTITIONS 16
#define MAX_REPLICAS 8
#define TOPIC_NAME_MAX 64
#define META_LINE_MAX 1024

//Partition metadata struct
struct partition_meta {
    int brokers[MAX_REPLICAS];
};

//Topic metadata struct
struct topic_meta {
    char name[TOPIC_NAME_MAX];
    int partitions;
    int replication;
    struct partition_meta parts[MAX_PARTITIONS];
    uint64_t retention_bytes;
};

void init_metadata(void);

//Asign partitions to brokers, starting from first_broker
void assign_partitions(struct topic_meta *topic, int num_brokers, int first_broker);

int add_topic(const struct topic_meta *topic);
int find_topic(const char *name, struct topic_meta *topic);
int list_topics(struct topic_meta *out, int max);
int topic_to_text(const struct topic_meta *topic, char *line, int max);
int text_to_topic(const char *line, struct topic_meta *topic);

//Saves and load topics to file
int save_topics(const char *path);
int load_topics(const char *path);