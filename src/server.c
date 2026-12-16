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

#define BACKLOG 32
#define MAX_WORKERS 32
#define TEAM_PREFIX "T4"

typedef struct {
    int fd;
    int capacity;
    int free_slots;
    int active;
} Worker;

static JobQueue job_queue;

static Worker workers[MAX_WORKERS];
static pthread_mutex_t workers_mutex = PTHREAD_MUTEX_INITIALIZER;

static int next_job_number = 1;
static pthread_mutex_t id_mutex = PTHREAD_MUTEX_INITIALIZER;

static volatile sig_atomic_t stopping = 0;
static int server_fd = -1;

static void handle_signal(int sig)
{
    (void)sig;
    stopping = 1;

    if (server_fd >= 0)
        close(server_fd);
}

static int register_worker(int fd, int capacity)
{
    pthread_mutex_lock(&workers_mutex);

    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!workers[i].active) {
            workers[i].fd = fd;
            workers[i].capacity = capacity;
            workers[i].free_slots = capacity;
            workers[i].active = 1;

            pthread_mutex_unlock(&workers_mutex);

            printf("server: worker registered, K=%d\n", capacity);
            fflush(stdout);

            return 0;
        }
    }

    pthread_mutex_unlock(&workers_mutex);
    return -1;
}

static void unregister_worker(int fd)
{
    pthread_mutex_lock(&workers_mutex);

    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].active && workers[i].fd == fd) {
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
        command
    );

    if (parsed != 3 || timeout < 1 ||
        priority < 0 || priority > 9) {
        const char *error = "ERROR INVALID_ARGUMENTS\n";
        send_all(fd, error, strlen(error));
        return;
    }

    Job job = {0};

    pthread_mutex_lock(&id_mutex);

    snprintf(job.id, sizeof(job.id),
             "%s-%d", TEAM_PREFIX, next_job_number++);

    pthread_mutex_unlock(&id_mutex);

    snprintf(job.command, sizeof(job.command), "%s", command);

    job.timeout = timeout;
    job.priority = priority;
    job.state = JOB_QUEUED;
    job.exit_code = -1;
    job.worker_id = -1;
    job.process_id = -1;

    if (queue_add(&job_queue, &job) < 0) {
        const char *error = "ERROR QUEUE_FULL\n";
        send_all(fd, error, strlen(error));
        return;
    }

    char response[64];

    snprintf(response, sizeof(response), "OK %s\n", job.id);

    if (send_all(fd, response, strlen(response)) < 0)
        return;

    printf("server: job accepted: %s\n", job.id);
    fflush(stdout);
}

static void *handle_connection(void *arg)
{
    int fd = *(int *)arg;
    free(arg);

    char message[MAX_MESSAGE];

    int result = recv_line(fd, message, sizeof(message));

    if (result <= 0) {
        close(fd);
        return NULL;
    }

    /* Worker connection */
    if (strncmp(message, "HELLO ", 6) == 0) {
        char *end;
        long capacity = strtol(message + 6, &end, 10);

        if (*end != '\0' || capacity < 1 || capacity > 1000 ||
            register_worker(fd, (int)capacity) < 0) {
            close(fd);
            return NULL;
        }

        while (!stopping) {
            result = recv_line(fd, message, sizeof(message));

            if (result <= 0)
                break;

            printf("server: worker message: %s\n", message);
        }

        unregister_worker(fd);
        close(fd);
        return NULL;
    }

    /* Client connection */
    do {
        if (strncmp(message, "SUBMIT ", 7) == 0) {
            handle_submit(fd, message);
        } else {
            const char *error = "ERROR NOT_IMPLEMENTED\n";
            if (send_all(fd, error, strlen(error)) < 0)
                break;
        }

        result = recv_line(fd, message, sizeof(message));

    } while (result > 0 && !stopping);

    close(fd);
    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 2) {
        fprintf(stderr, "Usage: ./server <port>\n");
        return 1;
    }

    char *end;
    long port = strtol(argv[1], &end, 10);

    if (*argv[1] == '\0' || *end != '\0' ||
        port < 1 || port > 65535) {
        fprintf(stderr, "Invalid port\n");
        return 1;
    }

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    signal(SIGPIPE, SIG_IGN);

    queue_init(&job_queue);

    for (int i = 0; i < MAX_WORKERS; i++)
        workers[i].fd = -1;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0) {
        perror("socket");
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
             sizeof(address)) < 0) {
        perror("bind");
        close(server_fd);
        return 1;
    }

    if (listen(server_fd, BACKLOG) < 0) {
        perror("listen");
        close(server_fd);
        return 1;
    }

    printf("server: listening on port %ld\n", port);
    fflush(stdout);

    while (!stopping) {
        int *client_fd = malloc(sizeof(int));

        if (client_fd == NULL)
            continue;

        *client_fd = accept(server_fd, NULL, NULL);

        if (*client_fd < 0) {
            free(client_fd);

            if (stopping)
                break;

            continue;
        }

        pthread_t thread;

        if (pthread_create(&thread, NULL,
                           handle_connection, client_fd) != 0) {
            close(*client_fd);
            free(client_fd);
            continue;
        }

        pthread_detach(thread);
    }

    if (server_fd >= 0)
        close(server_fd);

    printf("server: shutting down\n");
    fflush(stdout);

    return 0;
}