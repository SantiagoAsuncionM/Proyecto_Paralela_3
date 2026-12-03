# Distributed Message Broker

Project 3 for CI-0117 Parallel and Concurrent Programming (UCR, II-2026).

A Kafka-like message broker written in C. Each broker is an MPI process. Clients talk to the brokers over TCP using one JSON object per line. Brokers talk to each other only through MPI.

## Requirements

- Linux, GCC and make.
- Open MPI (`mpicc` and `mpirun`): `sudo apt install -y openmpi-bin libopenmpi-dev`

## Build

| Command | Description |
|---|---|
| `make` | Builds `bin/brokerd`, `bin/mbcli` and `bin/mbbench`. |
| `make test` | Builds and runs every test in `tests/`. Fails if any test fails. |
| `make sin_proteccion` | Rebuilds everything with `-DSIN_PROTECCION`. |
| `make clean` | Removes the binaries and the compiled tests. |

## Usage

### Brokers

```bash
mpirun -np 3 ./bin/brokerd
```

- `-np` is the number of brokers.
- Broker `i` listens for clients on TCP port `8080 + i` and stores its data in `data/b<i>/`.
- Broker 0 is also the controller (topic metadata) and the coordinator of the consumer groups.

Topics and logs are kept in `data/`, so they are loaded again when the brokers restart. To start from zero:

```bash
pkill brokerd; rm -rf data
```

### Client: mbcli

```
./bin/mbcli [-b port] <command>
```

`-b` chooses the broker to talk to (default `8080`, broker 0).

| Command | Description |
|---|---|
| `topic list` | Lists the topics with their partitions and replication factor. |
| `topic create <name> -p P -r R` | Creates a topic with `P` partitions and replication factor `R`. |
| `topic describe <name>` | Shows the leader, replicas, in-sync replicas, high watermark and log end of each partition. |
| `produce <topic> [-k key] [--acks 0\|1\|all]` | Sends one message per line read from standard input, until Ctrl-D. Prints the partition and offset of each message. |
| `consume <topic> -g <group> [--from-beginning]` | Joins the group and prints the messages of its partitions until Ctrl-C. Without `--from-beginning`, only new messages are read. |
| `group describe <group>` | Shows the owner, committed offset, high watermark and lag of each partition. |
| `broker pause <id>` | Pauses broker `id`: it stops answering and replicating. |
| `broker resume <id>` | Resumes broker `id`. |
| `shutdown` | Orderly shutdown of the whole cluster. |

Example:

```bash
./bin/mbcli topic create orders -p 3 -r 2
./bin/mbcli produce orders -k user7 --acks all
./bin/mbcli consume orders -g g1 --from-beginning
./bin/mbcli group describe g1
./bin/mbcli shutdown
```

If a message reaches a broker that is not the leader of its partition, the broker answers with the leader and `mbcli` sends the message again to that broker.

### Benchmark: mbbench

```
./bin/mbbench <topic> <messages> [producers] [runs] [acks] [consumers]
```

| Argument | Description |
|---|---|
| `topic` | Topic to use. It must already exist. |
| `messages` | Messages sent by **each** producer, with a value of 100 bytes. |
| `producers` | Producer threads (default 1, maximum 64). |
| `runs` | Repetitions (default 1). |
| `acks` | `0`, `1` or `all` (default `1`). |
| `consumers` | Consumer threads of a new group created on each run (default 0). |

Each run prints one line:

```
run, msgs_per_s, mb_per_s, median_us, p99_us, consumed_per_s
```

Example, with 16 producers, 5 runs, `acks=1` and 2 consumers:

```bash
./bin/mbcli topic create t1 -p 4 -r 1
./bin/mbbench t1 1250 16 5 1 2
```

If a message fails, or the consumers do not receive every message, a warning is printed to standard error.

## Tests

```bash
make test
```

| Test | Description |
|---|---|
| `test_outbox` | One producer thread leaves 1000 messages in the outbox and the main thread takes them out, in order and without losing any. |
| `test_metadata` | Round-robin partition assignment, conversion between text and topic, search, and saving and loading `meta.dat`. |
| `test_ping` | 3 brokers, each one sends `PING` to the next and an unknown message type that must time out without blocking. |
| `test_controller` | 3 brokers and 1 client: create, create again, replication greater than the number of brokers, list and describe. Every broker checks the topic, the assignment and `meta.dat`. |

## Race condition

`-DSIN_PROTECCION` removes the mutex that protects appending a message to a partition (`APPEND_LOCK` in `src/partition.c`). Without it, several producers can get the same offset, write over each other in the log, or grow the offset index at the same time.

```bash
# Terminal 1
make sin_proteccion
pkill brokerd; rm -rf data
mpirun -np 1 ./bin/brokerd

# Terminal 2
./bin/mbcli topic create t1 -p 1 -r 1
./bin/mbbench t1 1250 16 1 1 0
./bin/mbcli topic describe t1
```

16 producers send 20000 messages to a single partition. Without the mutex the broker crashes with a segmentation fault inside `realloc`, or `log_end` ends below 20000. With the normal build (`make clean && make`), every message is written and `log_end` is 20000.

## Repository

```
include/   headers
src/       brokerd, mbcli, mbbench and their modules
tests/     automated tests
bin/       compiled programs (created by make)
data/      broker data, one folder per broker (created at runtime)
```

## Team

- Miguel Fabricio Arias Vargas — C5C762
- Santiago Asunción Marín — C5C829
- Andrés Oreamuno Varela — A43842