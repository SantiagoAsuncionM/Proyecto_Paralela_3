#define _POSIX_C_SOURCE 200809L

#include "groups.h"
#include "metadata.h"
#include <pthread.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <stdio.h>

//One consumer inside a group
struct member {
    int used;            
    int id;                 
    int64_t last_seen_ms;  // last time it did sync
};

//One  group
struct group {
    int used;
    char name[GROUP_NAME_MAX];
    char topic[TOPIC_NAME_MAX];
    int partitions;
    int generation;                         
    int next_id;                           
    struct member members[MAX_MEMBERS];
    long long committed[MAX_PARTITIONS];    
};

static struct group g_groups[MAX_GROUPS];
static pthread_mutex_t g_groups_lock = PTHREAD_MUTEX_INITIALIZER;

//Current time in ms, used to know if a consumer is down
static int64_t now_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

//Finds a group by name
static struct group *find_locked(const char *name) {
    for (int i = 0; i < MAX_GROUPS; i++) {
        if (g_groups[i].used && strcmp(g_groups[i].name, name) == 0) {
            return &g_groups[i];
        }
    }
    return NULL;
}

//Finds a member by id
static struct member *member_locked(struct group *g, int member_id) {
    for (int i = 0; i < MAX_MEMBERS; i++) {
        if (g->members[i].used && g->members[i].id == member_id) {
            return &g->members[i];
        }
    }
    return NULL;
}

//Removes members that stopped syncing
static void expire_locked(struct group *g) {
    int64_t now = now_ms();
    int removed = 0;
    for (int i = 0; i < MAX_MEMBERS; i++) {
        if (g->members[i].used && now - g->members[i].last_seen_ms > MEMBER_TIMEOUT_MS) {
            g->members[i].used = 0;
            removed = 1;
        }
    }
    if (removed) {
        g->generation++;
    }
}

//Position of a member in the group
static int index_locked(struct group *g, int member_id, int *active) {
    int index = 0;
    int count = 0;
    for (int i = 0; i < MAX_MEMBERS; i++) {
        if (g->members[i].used) {
            count++;
            if (g->members[i].id < member_id) {
                index++;
            }
        }
    }
    *active = count;
    return index;
}

int group_join(const char *group, const char *topic, int partitions){

    pthread_mutex_lock(&g_groups_lock);

    struct group *g = find_locked(group);

    if (g == NULL) {
        // new group
        for (int i = 0; i < MAX_GROUPS && g == NULL; i++) {
            if (!g_groups[i].used) {
                g = &g_groups[i];
                memset(g, 0, sizeof(*g));
                g->used = 1;
                strncpy(g->name, group, GROUP_NAME_MAX - 1);
                strncpy(g->topic, topic, TOPIC_NAME_MAX - 1);
                g->partitions = partitions;
                g->next_id = 1;
                for (int p = 0; p < MAX_PARTITIONS; p++) {
                    g->committed[p] = -1;
                }
            }
        }
    }

    if (g == NULL || strcmp(g->topic, topic) != 0) {
        pthread_mutex_unlock(&g_groups_lock);
        return -1;
    }

    int id = -1;
    for (int i = 0; i < MAX_MEMBERS && id < 0; i++) {
        if (!g->members[i].used) {
            g->members[i].used = 1;
            g->members[i].id = g->next_id++;
            g->members[i].last_seen_ms = now_ms();
            id = g->members[i].id;
            g->generation++;         
        }
    }
    pthread_mutex_unlock(&g_groups_lock);
    return id;
}

int group_describe(const char *group, char *topic, size_t topic_max, int *owner, long long *committed, int max) {
    pthread_mutex_lock(&g_groups_lock);

    struct group *g = find_locked(group);
    if (g == NULL) {
        pthread_mutex_unlock(&g_groups_lock);
        return -1;
    }
    expire_locked(g);
    snprintf(topic, topic_max, "%s", g->topic);

    int count = g->partitions;
    if (count > max) {
        count = max;
    }
    for (int p = 0; p < count; p++) {
        owner[p] = -1;
        committed[p] = g->committed[p];
        
        for (int i = 0; i < MAX_MEMBERS; i++) {
            if (g->members[i].used) {
                int active = 0;
                int index = index_locked(g, g->members[i].id, &active);
                if (p % active == index) {
                    owner[p] = g->members[i].id;
                }
            }
        }
    }
    pthread_mutex_unlock(&g_groups_lock);
    return count;
}

int group_sync(const char *group, int member_id, int *generation, int *parts, int max) {

    pthread_mutex_lock(&g_groups_lock);

    struct group *g = find_locked(group);
    if (g == NULL) {
        pthread_mutex_unlock(&g_groups_lock);
        return -1;
    }
    expire_locked(g);

    struct member *m = member_locked(g, member_id);
    if (m == NULL) {                  
        pthread_mutex_unlock(&g_groups_lock);
        return -1;
    }

    m->last_seen_ms = now_ms();
    *generation = g->generation;

    int active = 0;
    int index = index_locked(g, member_id, &active);
    int count = 0;
    for (int p = 0; p < g->partitions && count < max; p++) {
        if (p % active == index) {
            parts[count++] = p;
        }
    }
    pthread_mutex_unlock(&g_groups_lock);
    return count;
}

int group_commit(const char *group, int member_id, int generation, int partition, long long offset) {
    int result = -1;
    pthread_mutex_lock(&g_groups_lock);

    struct group *g = find_locked(group);
    if (g != NULL && member_locked(g, member_id) != NULL && generation == g->generation && partition >= 0 && partition < g->partitions) {
        int active = 0;
        int index = index_locked(g, member_id, &active);
        if (partition % active == index) {      
            g->committed[partition] = offset;
            result = 0;
        }
    }
    pthread_mutex_unlock(&g_groups_lock);
    return result;
}

long long group_committed(const char *group, int partition) {
    long long offset = -1;
    pthread_mutex_lock(&g_groups_lock);
    struct group *g = find_locked(group);
    if (g != NULL && partition >= 0 && partition < g->partitions) {
        offset = g->committed[partition];
    }
    pthread_mutex_unlock(&g_groups_lock);
    return offset;
}

void group_leave(const char *group, int member_id) {
    pthread_mutex_lock(&g_groups_lock);
    struct group *g = find_locked(group);
    if (g != NULL) {
        struct member *m = member_locked(g, member_id);
        if (m != NULL) {
            m->used = 0;
            g->generation++;          
        }
    }
    pthread_mutex_unlock(&g_groups_lock);
}