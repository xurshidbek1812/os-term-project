#ifndef JOB_H
#define JOB_H

#define MAX_JOBS 1000
#define MAX_COMMAND_LENGTH 1024
#define MAX_OUTPUT_PATH 256
#define MAX_JOB_ID_LENGTH 32

typedef enum
{
    JOB_QUEUED,
    JOB_RUNNING,
    JOB_DONE,
    JOB_KILLED,
    JOB_CANCELLED
} JobState;

typedef struct
{
    char id[MAX_JOB_ID_LENGTH];
    char command[MAX_COMMAND_LENGTH];

    int timeout;
    int priority;

    JobState state;
    int exit_code;
    int termination_signal;
    int timed_out;

    char output_path[MAX_OUTPUT_PATH];

    int worker_id;
    int process_id;

} Job;

#endif