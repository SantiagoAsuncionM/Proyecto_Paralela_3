#pragma once
#include <stddef.h>
#define MAX_GROUPS 16
#define MAX_MEMBERS 16
#define GROUP_NAME_MAX 64
#define MEMBER_TIMEOUT_MS 3000

//Joins a group for a topic, creates the group if it doesn't exist
int group_join(const char *group, const char *topic, int partitions);

//Who has each partition and its last commit
int group_describe(const char *group, char *topic, size_t topic_max, int *owner, long long *committed, int max);

//Gives the partitions assigned to a member
int group_sync(const char *group, int member_id, int *generation, int *parts, int max);

//Saves the processed offset of a partition
int group_commit(const char *group, int member_id, int generation, int partition, long long offset);

//Returns the last committed offset of a partition, or -1 if there is none
long long group_committed(const char *group, int partition);

//Removes a member from the group
void group_leave(const char *group, int member_id);