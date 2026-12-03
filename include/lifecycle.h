#pragma once

void lifecycle_init(int rank, int size);

int lifecycle_is_paused(void);
int lifecycle_is_shutting_down(void);

int lifecycle_pause_broker(int target);
int lifecycle_resume_broker(int target);

int lifecycle_shutdown_cluster(void);

void lifecycle_handle(int source, int req_id, int tag);
