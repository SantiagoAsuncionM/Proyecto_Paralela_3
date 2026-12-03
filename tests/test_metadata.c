//Metadata unit test

//Test round robin assignment, text/topic conversion, topic management, save/load topics from a file

//Build: make bin/test_metadata
//Run: ./bin/test_metadata
#include "metadata.h"

#include <stdio.h>
#include <string.h>

static int g_failures = 0;

static void check(int condition, const char *what) {
    if (!condition) {
        printf("FALLO en %s\n", what);
        g_failures++;
    }
}

//test helper, checks if 2 topics are identical
static int same_topic(const struct topic_meta *a, const struct topic_meta *b) {
    if (strcmp(a->name, b->name) != 0) {
        return 0;
    }

    if ((a->partitions != b->partitions) || (a->replication != b->replication)
        || (a->retention_bytes != b->retention_bytes)) {
        return 0;
    }

    for (int p = 0; p < a->partitions; p++) {
        for (int r = 0; r < a->replication; r++) {
            if (a->parts[p].brokers[r] != b->parts[p].brokers[r]) {
                return 0;
            }
        }
    }

    return 1;
}

int main(void) {
    const char *path = "test_meta.dat";
    struct topic_meta topic;
    struct topic_meta other;
    struct topic_meta all[MAX_TOPICS];
    char line[META_LINE_MAX];

    memset(&topic, 0, sizeof(topic));
    strcpy(topic.name, "orders");
    topic.partitions = 3;
    topic.replication = 2;

    init_metadata();
    assign_partitions(&topic, 3, 0);

    //round robin assignment
    check((topic.parts[0].brokers[0] == 0) && (topic.parts[0].brokers[1] == 1), "asignar la particion 0");
    check((topic.parts[1].brokers[0] == 1) && (topic.parts[1].brokers[1] == 2), "asignar la particion 1");
    check((topic.parts[2].brokers[0] == 2) && (topic.parts[2].brokers[1] == 0), "round robin, de vuelta a broker 0");

    //text/topic conversion
    int len = topic_to_text(&topic, line, sizeof(line));
    check((len > 0) && (strcmp(line, "orders 3 2 0 1 1 2 2 0 0") == 0), "convertir topico a texto");
    check((text_to_topic(line, &other) == 0) && same_topic(&topic, &other)
          && (other.retention_bytes == 0), "convertir texto a topico");
    check(text_to_topic("orders x 2", &other) == -1, "rechazar linea invalida");

    topic.retention_bytes = 4096;
    len = topic_to_text(&topic, line, sizeof(line));
    check((len > 0) && (strcmp(line, "orders 3 2 0 1 1 2 2 0 4096") == 0),
          "convertir topico con retention_bytes a texto");
    check((text_to_topic(line, &other) == 0) && same_topic(&topic, &other)
          && (other.retention_bytes == 4096), "recuperar retention_bytes desde texto");
    topic.retention_bytes = 0;

    //topic management
    check(add_topic(&topic) == 0, "agregar topico");
    check(add_topic(&topic) == -1, "rechazar topico repetido");
    check((find_topic("orders", &other) == 1) && same_topic(&topic, &other), "encontrar topico");
    check((list_topics(all, MAX_TOPICS) == 1) && same_topic(&topic, &all[0]), "listar topicos");

    //save/load topics from a file
    check(save_topics(path) == 0, "guardar en disco");
    init_metadata();
    check(find_topic("orders", &other) == 0, "vaciar tabla");
    check(load_topics(path) == 1, "cargar desde disco");
    check((find_topic("orders", &other) == 1) && same_topic(&topic, &other), "recuperar topico tras carga");
    remove(path);

    //save/load topics from a file
    check(save_topics(path) == 0, "guardar en disco");
    init_metadata();
    check(find_topic("orders", &other) == 0, "vaciar tabla");
    check(load_topics(path) == 1, "cargar desde disco");
    check((find_topic("orders", &other) == 1) && same_topic(&topic, &other), "recuperar topico tras carga");
    remove(path);

    if (g_failures == 0) {
        printf("OK\n");
        return 0;
    }
    return 1;
}