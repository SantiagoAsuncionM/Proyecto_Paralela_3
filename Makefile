CC = mpicc
CFLAGS = -std=c2x -Wall -Wextra -pedantic -O2 -pthread -Iinclude

all: bin/brokerd bin/mbcli bin/mbbench

bin/brokerd: src/brokerd.c src/mpi_cycle.c src/outbox.c src/metadata.c src/controller.c src/partition.c src/partition_table.c src/net_server.c src/net_util.c src/groups.c src/lifecycle.c src/replication.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/test_outbox: tests/test_outbox.c src/outbox.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/test_metadata: tests/test_metadata.c src/metadata.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/test_ping: tests/test_ping.c src/mpi_cycle.c src/outbox.c src/controller.c src/metadata.c src/partition.c src/partition_table.c src/lifecycle.c src/replication.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/test_controller: tests/test_controller.c src/mpi_cycle.c src/outbox.c src/controller.c src/metadata.c src/partition.c src/partition_table.c src/lifecycle.c src/replication.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/mbcli: src/mbcli.c src/net_util.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

bin/mbbench: src/mbbench.c src/net_util.c
	mkdir -p bin
	$(CC) $(CFLAGS) -o $@ $^

integration: bin/brokerd
	MB_BROKERD=./bin/brokerd python3 tests/integration_test.py

test: bin/test_outbox bin/test_metadata bin/test_ping bin/test_controller integration
	./bin/test_outbox
	./bin/test_metadata
	mpirun -np 3 ./bin/test_ping
	mpirun -np 4 ./bin/test_controller

sin_proteccion:
	$(MAKE) clean
	$(MAKE) all CFLAGS="$(CFLAGS) -DSIN_PROTECCION"

clean:
	rm -rf bin

.PHONY: all test clean sin_proteccion