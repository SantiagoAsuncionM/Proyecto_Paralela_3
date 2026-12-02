#pragma once

//Starts the TCP server
//Returns 0 on success, -1 on error
int net_server_start(unsigned short port, int rank);

//Stops accepting new clients
void net_server_stop(void);

//Waits for  all client threads, frees resources
void net_server_wait(void);

//Returns 1 if the broker is paused 
int net_server_is_paused(void);