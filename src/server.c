#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>
#include <signal.h>

#include "protocol.h"
#include "net.h"
#include "job.h"
#include "queue.h"
#include "journal.h"

#define BACKLOG 32
#define MAX_WORKERS 32
#define TEAM_PREFIX "T4"

typedef struct
{
    int fd;
    int capacity;
    int free_slots;
    int active;
    pthread_mutex_t send_mutex;
} Worker;

static JobQueue job_queue;
static Worker workers[MAX_WORKERS];

static pthread_mutex_t workers_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t id_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t journal_mutex = PTHREAD_MUTEX_INITIALIZER;

static int next_job_number = 1;
static int journal_fd = -1;

static volatile sig_atomic_t stopping = 0;
static int server_fd = -1;

/* ---------------- SIGNAL HANDLING ---------------- */

static void handle_signal(int sig)
{
    (void)sig;
    stopping = 1;

    if (server_fd >= 0)
        close(server_fd);
}

/* ---------------- JOB TABLE ---------------- */

static int add_job_to_table(const Job *job)
{
    pthread_mutex_lock(&job_queue.mutex);

    if (job_queue.count >= MAX_JOBS)
    {
        pthread_mutex_unlock(&job_queue.mutex);
        return -1;
    }

    job_queue.jobs[job_queue.count++] = *job;

    pthread_mutex_unlock(&job_queue.mutex);
    return 0;
}

static void replay_journal(void)
{
    int fd = journal_read_open("jobs.log");

    if (fd < 0)
        return;

    char line[JOURNAL_LINE];

    while (journal_next(fd, line, sizeof(line)) == 1)
    {
        if (strncmp(line, "SUBMIT ", 7) == 0)
        {
            Job job = {0};
            int parsed = sscanf(
                line + 7,
                "%31s %d %d %1023[^\n]",
                job.id,
                &job.timeout,
                &job.priority,
                job.command);

            if (parsed != 4)
                continue;

            job.state = JOB_QUEUED;
            job.exit_code = -1;
            job.worker_id = -1;
            job.process_id = -1;

            if (add_job_to_table(&job) == 0)
            {
                int number;

                if (sscanf(job.id, "T4-%d", &number) == 1 &&
                    number >= next_job_number)
                {
                    next_job_number = number + 1;
                }
            }
        }
        else if (strncmp(line, "STATE ", 6) == 0)
        {
            char id[MAX_JOB_ID_LENGTH];
            char state[32];

            int exit_code = -1;
            int termination_signal = 0;
            int timed_out = 0;

            int parsed = sscanf(
                line + 6,
                "%31s %31s %d %d %d",
                id,
                state,
                &exit_code,
                &termination_signal,
                &timed_out
            );

            if (parsed < 2)
                continue;

            pthread_mutex_lock(&job_queue.mutex);

            for (int i = 0; i < job_queue.count; i++)
            {
                Job *job = &job_queue.jobs[i];

                if (strcmp(job->id, id) != 0)
                    continue;

                if (strcmp(state, "RUNNING") == 0)
                {
                    job->state = JOB_QUEUED;
                }
                else if (strcmp(state, "DONE") == 0)
                {
                    job->state = JOB_DONE;
                }
                else if (strcmp(state, "KILLED") == 0)
                {
                    job->state = JOB_KILLED;
                }
                else if (strcmp(state, "CANCELLED") == 0)
                {
                    job->state = JOB_CANCELLED;
                }

                if (parsed >= 5)
                {
                    job->exit_code = exit_code;
                    job->termination_signal = termination_signal;
                    job->timed_out = timed_out;
                }

                break;
            }

            pthread_mutex_unlock(&job_queue.mutex);
        }
        {
            char id[MAX_JOB_ID_LENGTH];
            char state[32];

            if (sscanf(line + 6, "%31s %31s", id, state) != 2)
                continue;

            pthread_mutex_lock(&job_queue.mutex);

            for (int i = 0; i < job_queue.count; i++)
            {
                if (strcmp(job_queue.jobs[i].id, id) == 0)
                {
                    if (strcmp(state, "RUNNING") == 0)
                    {
                        /* Running jobs are requeued after a restart. */
                        job_queue.jobs[i].state = JOB_QUEUED;
                    }
                    else if (strcmp(state, "DONE") == 0)
                    {
                        job_queue.jobs[i].state = JOB_DONE;
                    }
                    else if (strcmp(state, "KILLED") == 0)
                    {
                        job_queue.jobs[i].state = JOB_KILLED;
                    }
                    else if (strcmp(state, "CANCELLED") == 0)
                    {
                        job_queue.jobs[i].state = JOB_CANCELLED;
                    }
                    break;
                }
            }

            pthread_mutex_unlock(&job_queue.mutex);
        }
    }

    journal_read_close(fd);

    printf("server: journal replay complete, %d jobs restored\n",
           job_queue.count);
}

/* ---------------- JOURNALLED SUBMISSION ---------------- */

static void handle_submit(int fd, const char *message)
{
    int timeout;
    int priority;
    char command[MAX_COMMAND_LENGTH];

    int parsed = sscanf(
        message + 7,
        "%d %d %1023[^\n]",
        &timeout,
        &priority,
        command);

    if (parsed != 3 || timeout < 1 ||
        priority < 0 || priority > 9)
    {
        const char *error = "ERROR INVALID_ARGUMENTS\n";
        send_all(fd, error, strlen(error));
        return;
    }

    Job job = {0};

    pthread_mutex_lock(&id_mutex);

    snprintf(job.id, sizeof(job.id),
             "%s-%d", TEAM_PREFIX, next_job_number);

    char journal_line[JOURNAL_LINE];

    int length = snprintf(
        journal_line,
        sizeof(journal_line),
        "SUBMIT %s %d %d %s",
        job.id,
        timeout,
        priority,
        command);

    if (length < 0 || (size_t)length >= sizeof(journal_line))
    {
        pthread_mutex_unlock(&id_mutex);
        const char *error = "ERROR INVALID_ARGUMENTS\n";
        send_all(fd, error, strlen(error));
        return;
    }

    pthread_mutex_lock(&journal_mutex);

    if (journal_append(journal_fd, journal_line) < 0)
    {
        pthread_mutex_unlock(&journal_mutex);
        pthread_mutex_unlock(&id_mutex);

        const char *error = "ERROR JOURNAL_FAILURE\n";
        send_all(fd, error, strlen(error));
        return;
    }

    pthread_mutex_unlock(&journal_mutex);

    next_job_number++;

    pthread_mutex_unlock(&id_mutex);

    snprintf(job.command, sizeof(job.command), "%s", command);

    job.timeout = timeout;
    job.priority = priority;
    job.state = JOB_QUEUED;
    job.exit_code = -1;
    job.worker_id = -1;
    job.process_id = -1;

    if (add_job_to_table(&job) < 0)
    {
        fprintf(stderr, "server: job table full after journal append\n");
        return;
    }

    char response[64];

    snprintf(response, sizeof(response), "OK %s\n", job.id);

    send_all(fd, response, strlen(response));

    printf("server: accepted job %s\n", job.id);
    fflush(stdout);
}

/* ---------------- WORKER MANAGEMENT ---------------- */

static int register_worker(int fd, int capacity)
{
    pthread_mutex_lock(&workers_mutex);

    for (int i = 0; i < MAX_WORKERS; i++)
    {
        if (!workers[i].active)
        {
            workers[i].fd = fd;
            workers[i].capacity = capacity;
            workers[i].free_slots = capacity;
            workers[i].active = 1;

            pthread_mutex_unlock(&workers_mutex);

            printf("server: worker registered, K=%d\n", capacity);
            fflush(stdout);

            return i;
        }
    }

    pthread_mutex_unlock(&workers_mutex);
    return -1;
}

static void unregister_worker(int fd)
{
    pthread_mutex_lock(&workers_mutex);

    for (int i = 0; i < MAX_WORKERS; i++)
    {
        if (workers[i].active && workers[i].fd == fd)
        {
            workers[i].active = 0;
            workers[i].fd = -1;
            workers[i].capacity = 0;
            workers[i].free_slots = 0;
            break;
        }
    }

    pthread_mutex_unlock(&workers_mutex);

    printf("server: worker disconnected\n");
    fflush(stdout);
}

/* ---------------- SCHEDULER ---------------- */

static void *scheduler_thread(void *arg)
{
    (void)arg;

    while (!stopping)
    {
        int worker_index = -1;
        int worker_fd = -1;

        pthread_mutex_lock(&workers_mutex);

        for (int i = 0; i < MAX_WORKERS; i++)
        {
            if (workers[i].active && workers[i].free_slots > 0)
            {
                worker_index = i;
                worker_fd = workers[i].fd;
                break;
            }
        }

        pthread_mutex_unlock(&workers_mutex);

        if (worker_index < 0)
        {
            usleep(100000);
            continue;
        }

        Job job;
        int found = -1;

        pthread_mutex_lock(&job_queue.mutex);

        for (int i = 0; i < job_queue.count; i++)
        {
            if (job_queue.jobs[i].state == JOB_QUEUED)
            {
                job = job_queue.jobs[i];
                found = i;
                break;
            }
        }

        pthread_mutex_unlock(&job_queue.mutex);

        if (found < 0)
        {
            usleep(100000);
            continue;
        }

        char message[MAX_MESSAGE];

        int length = snprintf(
            message,
            sizeof(message),
            "JOB %s %d %d %s\n",
            job.id,
            job.timeout,
            job.priority,
            job.command);

        if (length < 0 || (size_t)length >= sizeof(message))
        {
            usleep(100000);
            continue;
        }

        char journal_line[JOURNAL_LINE];

        snprintf(journal_line, sizeof(journal_line),
                 "STATE %s RUNNING", job.id);

        pthread_mutex_lock(&journal_mutex);

        if (journal_append(journal_fd, journal_line) < 0)
        {
            pthread_mutex_unlock(&journal_mutex);
            fprintf(stderr, "server: cannot journal RUNNING state\n");
            usleep(100000);
            continue;
        }

        pthread_mutex_unlock(&journal_mutex);

        pthread_mutex_lock(&job_queue.mutex);

        if (found < job_queue.count &&
            strcmp(job_queue.jobs[found].id, job.id) == 0 &&
            job_queue.jobs[found].state == JOB_QUEUED)
        {
            job_queue.jobs[found].state = JOB_RUNNING;
        }
        else
        {
            pthread_mutex_unlock(&job_queue.mutex);
            usleep(100000);
            continue;
        }

        pthread_mutex_unlock(&job_queue.mutex);

        pthread_mutex_lock(&workers_mutex);

        int valid = workers[worker_index].active &&
                    workers[worker_index].fd == worker_fd &&
                    workers[worker_index].free_slots > 0;

        if (valid)
            workers[worker_index].free_slots--;

        pthread_mutex_unlock(&workers_mutex);

        if (!valid)
        {
            pthread_mutex_lock(&job_queue.mutex);
            job_queue.jobs[found].state = JOB_QUEUED;
            pthread_mutex_unlock(&job_queue.mutex);
            usleep(100000);
            continue;
        }

        int sent = send_all(worker_fd, message, (size_t)length);

        if (sent < 0)
        {
            pthread_mutex_lock(&workers_mutex);

            if (workers[worker_index].active &&
                workers[worker_index].fd == worker_fd)
            {
                workers[worker_index].free_slots++;
            }

            pthread_mutex_unlock(&workers_mutex);

            pthread_mutex_lock(&job_queue.mutex);
            job_queue.jobs[found].state = JOB_QUEUED;
            pthread_mutex_unlock(&job_queue.mutex);

            continue;
        }

        printf("server: dispatched job %s to worker %d\n",
               job.id, worker_index);
        fflush(stdout);
    }

    return NULL;
}

static int save_job_output(const char *job_id,
                           const char *output,
                           size_t output_length)
{
    char path[MAX_OUTPUT_PATH];

    snprintf(path, sizeof(path), "out/%s.out", job_id);

    FILE *file = fopen(path, "wb");

    if (file == NULL)
        return -1;

    if (output_length > 0 &&
        fwrite(output, 1, output_length, file) != output_length)
    {
        fclose(file);
        return -1;
    }

    if (fflush(file) != 0 || fsync(fileno(file)) != 0)
    {
        fclose(file);
        return -1;
    }

    if (fclose(file) != 0)
        return -1;

    return 0;
}

static int handle_worker_result(int fd, const char *message)
{
    char job_id[MAX_JOB_ID_LENGTH];
    int exit_code;
    int signal_number;
    int timed_out;
    int output_length;

    if (sscanf(message,
               "RESULT %31s %d %d %d %d",
               job_id,
               &exit_code,
               &signal_number,
               &timed_out,
               &output_length) != 5)
        return -1;

    if (output_length < 0 || output_length > MAX_OUTPUT)
        return -1;

    char *output = malloc((size_t)output_length + 1);

    if (output == NULL)
        return -1;

    if (recv_exact(fd, output, (size_t)output_length) != 1)
    {
        free(output);
        return -1;
    }

    output[output_length] = '\0';

    if (save_job_output(job_id, output,
                        (size_t)output_length) < 0)
    {
        free(output);
        return -1;
    }

    free(output);

    JobState new_state =
        (timed_out || signal_number != 0)
        ? JOB_KILLED : JOB_DONE;

    char state_name[16];

    snprintf(state_name, sizeof(state_name), "%s",
             new_state == JOB_DONE ? "DONE" : "KILLED");

    char journal_line[JOURNAL_LINE];

    snprintf(journal_line, sizeof(journal_line),
             "STATE %s %s %d %d %d",
             job_id, state_name, exit_code,
             signal_number, timed_out);

    pthread_mutex_lock(&job_queue.mutex);

    Job *job = NULL;

    for (int i = 0; i < job_queue.count; i++)
    {
        if (strcmp(job_queue.jobs[i].id, job_id) == 0)
        {
            job = &job_queue.jobs[i];
            break;
        }
    }

    if (job == NULL || job->state != JOB_RUNNING)
    {
        pthread_mutex_unlock(&job_queue.mutex);
        return -1;
    }

    pthread_mutex_lock(&journal_mutex);

    int journal_result = journal_append(journal_fd, journal_line);

    pthread_mutex_unlock(&journal_mutex);

    if (journal_result == 0)
    {
        job->state = new_state;
        job->exit_code = exit_code;
        job->termination_signal = signal_number;
        job->timed_out = timed_out;
        snprintf(job->output_path, sizeof(job->output_path),
                 "out/%s.out", job_id);
    }

    pthread_mutex_unlock(&job_queue.mutex);

    if (journal_result < 0)
        return -1;

    pthread_mutex_lock(&workers_mutex);

    for (int i = 0; i < MAX_WORKERS; i++)
    {
        if (workers[i].active && workers[i].fd == fd)
        {
            if (workers[i].free_slots < workers[i].capacity)
                workers[i].free_slots++;
            break;
        }
    }

    pthread_mutex_unlock(&workers_mutex);

    printf("server: completed job %s\n", job_id);
    fflush(stdout);

    return 0;
}

/* ---------------- CONNECTION HANDLING ---------------- */

static void *handle_connection(void *arg)
{
    int fd = *(int *)arg;
    free(arg);

    char message[MAX_MESSAGE];

    int result = recv_line(fd, message, sizeof(message));

    if (result <= 0)
    {
        close(fd);
        return NULL;
    }

    if (strncmp(message, "HELLO ", 6) == 0)
    {
        char *end;
        long capacity = strtol(message + 6, &end, 10);

        if (*end != '\0' || capacity < 1 ||
            capacity > 1000 ||
            register_worker(fd, (int)capacity) < 0)
        {
            close(fd);
            return NULL;
        }

        while (!stopping)
        {
            result = recv_line(fd, message, sizeof(message));
            if (result <= 0)
                break;

            if (strncmp(message, "RESULT ", 7) == 0)
            {
                if (handle_worker_result(fd, message) < 0)
                {
                    fprintf(stderr, "server: failed to process worker result\n");
                    break;
                }
            }
            else
            {
                printf("server: worker message: %s\n", message);
            }
        }

        unregister_worker(fd);
        close(fd);
        return NULL;
    }

    do
    {
        if (strncmp(message, "SUBMIT ", 7) == 0)
        {
            handle_submit(fd, message);
        }
        else
        {
            const char *error = "ERROR NOT_IMPLEMENTED\n";

            if (send_all(fd, error, strlen(error)) < 0)
                break;
        }

        result = recv_line(fd, message, sizeof(message));

    } while (result > 0 && !stopping);

    close(fd);
    return NULL;
}

/* ---------------- MAIN ---------------- */

int main(int argc, char *argv[])
{
    if (argc != 2)
    {
        fprintf(stderr, "Usage: ./server <port>\n");
        return 1;
    }

    char *end;
    long port = strtol(argv[1], &end, 10);

    if (*argv[1] == '\0' || *end != '\0' ||
        port < 1 || port > 65535)
    {
        fprintf(stderr, "Invalid port\n");
        return 1;
    }

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    signal(SIGPIPE, SIG_IGN);

    queue_init(&job_queue);

    for (int i = 0; i < MAX_WORKERS; i++)
        workers[i].fd = -1;

    journal_fd = journal_open("jobs.log");

    if (journal_fd < 0)
    {
        perror("jobs.log");
        return 1;
    }

    replay_journal();

    server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0)
    {
        perror("socket");
        close(journal_fd);
        return 1;
    }

    int opt = 1;

    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR,
               &opt, sizeof(opt));

    struct sockaddr_in address;
    memset(&address, 0, sizeof(address));

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons((unsigned short)port);

    if (bind(server_fd, (struct sockaddr *)&address,
             sizeof(address)) < 0)
    {
        perror("bind");
        close(server_fd);
        close(journal_fd);
        return 1;
    }

    if (listen(server_fd, BACKLOG) < 0)
    {
        perror("listen");
        close(server_fd);
        close(journal_fd);
        return 1;
    }

    pthread_t scheduler;

    if (pthread_create(&scheduler, NULL,
                       scheduler_thread, NULL) != 0)
    {
        perror("scheduler thread");
        close(server_fd);
        close(journal_fd);
        return 1;
    }

    printf("server: listening on port %ld\n", port);
    fflush(stdout);

    while (!stopping)
    {
        int *client_fd = malloc(sizeof(int));

        if (client_fd == NULL)
            continue;

        *client_fd = accept(server_fd, NULL, NULL);

        if (*client_fd < 0)
        {
            free(client_fd);

            if (stopping)
                break;

            continue;
        }

        pthread_t thread;

        if (pthread_create(&thread, NULL,
                           handle_connection, client_fd) != 0)
        {
            close(*client_fd);
            free(client_fd);
            continue;
        }

        pthread_detach(thread);
    }

    stopping = 1;
    pthread_join(scheduler, NULL);

    if (server_fd >= 0)
        close(server_fd);

    close(journal_fd);

    printf("server: shutting down\n");
    return 0;
}