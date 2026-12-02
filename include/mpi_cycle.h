#pragma once

#define MPI_REQUEST_TIMEOUT_SEC 5

//Message types between brokers
enum mpi_msg_type {
    MSG_REPLY       = 1,
    MSG_PING        = 2,
    MSG_FORWARD     = 3,
    MSG_META_UPDATE = 4,
    MSG_META_ACK    = 5,
    MSG_SHUTDOWN    = 6,
    MSG_FETCH = 7,
    MSG_PAUSE = 8, 
    MSG_RESUME = 9,,
    MSG_SHUTDOWN    = 6
};

//Prepares outbox queue and pending table
void mpi_cycle_init(void);

//Main thread loop, only one calling MPI
//Sends messages in outbox, receives and handles messages from other brokers
void mpi_cycle_run(void);

//Cycle stop request
void mpi_cycle_stop(void);

//Sends a message to another broker, waits for the reply
//Returns reply length, -1 on error or timeout
int mpi_request(int dest, int type, const void *body, int len,
                void *reply, int reply_max);

//Sends a message to another broker, don't wait for reply
//Returns 0 if queued, -1 if body too long
int mpi_send_async(int dest, int type, const void *body, int len);

//Sends a message inmediatetly, only from the main thread inside the MPI cycle
//Returns 0 if sent, -1 if there is no room or memory
int mpi_cycle_send(int dest, int type, int req_id, const void *body, int len);