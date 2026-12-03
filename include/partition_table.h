#pragma once

#include "metadata.h"
#include "partition.h"

#define MAX_BROKER_PARTITIONS (MAX_TOPICS * MAX_PARTITIONS)

void partition_table_init(int rank, const char *data_dir);

int partition_table_open_topic(const struct topic_meta *topic);

int partition_table_open_all(void);

struct partition *partition_table_open(const char *topic, int id);

struct partition *partition_table_find(const char *topic, int id);
int partition_table_check_replicas(int timeout_ms);
void partition_table_begin_close_all(void);
void partition_table_close_all(void);
