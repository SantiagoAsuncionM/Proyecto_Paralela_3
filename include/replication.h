#pragma once

#include "metadata.h"
#include "partition.h"

int replication_describe(int leader, const char *topic, int partition,
    struct partition_info *info);

void replication_handle_describe(int source, int req_id, const char *body, int len);

void replication_init(int rank);

int replication_start(void);

int replication_start_topic(const struct topic_meta *topic);
void replication_handle_fetch(int source, int req_id, const char *body, int len);

void replication_set_paused(int paused);
void replication_request_stop(void);
void replication_stop(void);