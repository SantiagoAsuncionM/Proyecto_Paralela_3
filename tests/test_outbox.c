//*** Outbox unit test ***

//Checks that outbox deliver all messages recieved from a producer thread, in order

//Build: make bin/test_outbox
//Run: ./bin/test_outbox

#include "outbox.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

#define TOTAL_ITEMS 1000//Number of test messages

static struct outbox g_queue;

static void *producer(void *arg) {
    struct outbox_item *item = malloc(sizeof(struct outbox_item));
    for (int i = 0; i < TOTAL_ITEMS; i++) {
        item->dest = 0;
        item->tag = 0;
        item->req_id = i;
        item->len = 0;
        outbox_push(&g_queue, item);
    }
    free(item);
    return NULL;
}

int main(void) {
    struct outbox_item *item = malloc(sizeof(struct outbox_item));
    pthread_t thread;
    int expected = 0;
    int errors = 0;

    outbox_init(&g_queue);
    pthread_create(&thread, NULL, producer, NULL);

    while (expected < TOTAL_ITEMS) {
        if (outbox_pop(&g_queue, item)) {
            if (item->req_id != expected) {
                errors++;
            }
            expected++;
        }
    }

    pthread_join(thread, NULL);
    outbox_destroy(&g_queue);
    free(item);

    if (errors == 0) {
        printf("OK, %d mensajes en orden\n", TOTAL_ITEMS);
        return 0;
    }
    printf("FALLO, %d mensajes fuera de orden\n", errors);
    return 1;
}
