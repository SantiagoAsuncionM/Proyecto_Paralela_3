#pragma once


void init_controller(int rank, int brokers_count, const char *data_dir);

//Handle request forwarded to controller, only controller runs it
void handle_request(int source, int req_id, const char *line, int len);

//Update metadata in a broker distint that controller, send acknowledgment
void meta_update(int source, const char *line, int len);

//Checks acknowledgment confirmation from all brokers, only controller
void meta_ack(void);