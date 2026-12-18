#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <errno.h>
#include <fcntl.h>
#include <time.h>
#include <poll.h>

#include "protocol.h"
#include "net.h"

#define BUFFER_SIZE 2048

static volatile sig_atomic_t stopping = 0;

static void handle_signal(int sig)
{
    (void)sig;
    stopping = 1;
}

static int handle_job(const char *message, int sock)
{
    char job_id[MAX_JOB_ID];
    char command[MAX_COMMAND];
    int timeout, priority;

    if (sscanf(message, "JOB %31s %d %d %1023[^\n]",
               job_id, &timeout, &priority, command) != 4 ||
        timeout < 1)
        return -1;

    int pipefd[2];

    if (pipe(pipefd) < 0)
        return -1;

    pid_t pid = fork();

    if (pid < 0)
    {
        close(pipefd[0]);
        close(pipefd[1]);
        return -1;
    }

    if (pid == 0)
    {
        close(pipefd[0]);
        setpgid(0, 0);

        dup2(pipefd[1], STDOUT_FILENO);
        dup2(pipefd[1], STDERR_FILENO);
        close(pipefd[1]);

        execl("/bin/sh", "sh", "-c", command, (char *)NULL);
        _exit(127);
    }

    close(pipefd[1]);
    setpgid(pid, pid);

    int flags = fcntl(pipefd[0], F_GETFL, 0);
    fcntl(pipefd[0], F_SETFL, flags | O_NONBLOCK);

    char output[MAX_OUTPUT];
    size_t output_length = 0;

    int child_done = 0;
    int pipe_eof = 0;
    int timed_out = 0;
    int status = 0;
    int kill_sent = 0;

    struct timespec start;
    clock_gettime(CLOCK_MONOTONIC, &start);

    printf("worker: executing %s (PID %ld)\n",
           job_id, (long)pid);
    fflush(stdout);

    while (!child_done || !pipe_eof)
    {
        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);

        double elapsed =
            (now.tv_sec - start.tv_sec) +
            (now.tv_nsec - start.tv_nsec) / 1000000000.0;

        if (!child_done && !kill_sent &&
            (elapsed >= timeout || stopping))
        {
            timed_out = !stopping;
            kill(-pid, SIGKILL);
            kill_sent = 1;
        }

        struct pollfd pfd = {
            .fd = pipefd[0],
            .events = POLLIN | POLLHUP};

        poll(&pfd, 1, 100);

        char buffer[4096];
        ssize_t n;

        while ((n = read(pipefd[0], buffer, sizeof(buffer))) > 0)
        {
            size_t available = MAX_OUTPUT - output_length;
            size_t copy = (size_t)n < available
                              ? (size_t)n
                              : available;

            if (copy > 0)
            {
                memcpy(output + output_length, buffer, copy);
                output_length += copy;
            }
        }

        if (n == 0)
            pipe_eof = 1;
        else if (n < 0 && errno != EAGAIN &&
                 errno != EWOULDBLOCK && errno != EINTR)
            pipe_eof = 1;

        if (!child_done)
        {
            pid_t result = waitpid(pid, &status, WNOHANG);

            if (result == pid)
                child_done = 1;
            else if (result < 0 && errno != EINTR)
                child_done = 1;
        }

        if (child_done && !pipe_eof && !kill_sent)
        {
            kill(-pid, SIGKILL);
            kill_sent = 1;
        }
    }

    close(pipefd[0]);

    if (stopping)
        return -1;

    int exit_code = -1;
    int signal_number = 0;

    if (WIFEXITED(status))
        exit_code = WEXITSTATUS(status);
    else if (WIFSIGNALED(status))
        signal_number = WTERMSIG(status);

    char header[128];

    int length = snprintf(
        header, sizeof(header),
        "RESULT %s %d %d %d %zu\n",
        job_id, exit_code, signal_number,
        timed_out, output_length);

    if (length < 0 || (size_t)length >= sizeof(header))
        return -1;

    if (send_all(sock, header, (size_t)length) < 0 ||
        send_all(sock, output, output_length) < 0)
        return -1;

    printf("worker: reported result for %s\n", job_id);
    fflush(stdout);

    return 0;
}

int main(int argc, char *argv[])
{
    if (argc != 3 && argc != 4)
    {
        fprintf(stderr,
                "Usage: ./worker <server-host> <server-port> [K]\n");
        return 1;
    }

    const char *server_host = argv[1];

    char *end;
    long port = strtol(argv[2], &end, 10);

    if (*argv[2] == '\0' || *end != '\0' ||
        port < 1 || port > 65535)
    {
        fprintf(stderr, "Invalid server port\n");
        return 1;
    }

    long max_jobs = 1;

    if (argc == 4)
    {
        max_jobs = strtol(argv[3], &end, 10);

        if (*argv[3] == '\0' || *end != '\0' ||
            max_jobs < 1 || max_jobs > 1000)
        {
            fprintf(stderr, "Invalid worker capacity K\n");
            return 1;
        }
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);

    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    int sock = socket(AF_INET, SOCK_STREAM, 0);

    if (sock < 0)
    {
        perror("socket");
        return 1;
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));

    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((unsigned short)port);

    if (inet_pton(AF_INET, server_host,
                  &server_addr.sin_addr) != 1)
    {
        fprintf(stderr, "Invalid IPv4 server address\n");
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&server_addr,
                sizeof(server_addr)) < 0)
    {
        perror("connect");
        close(sock);
        return 1;
    }

    char hello[64];
    snprintf(hello, sizeof(hello), "HELLO %ld\n", max_jobs);

    if (send_all(sock, hello, strlen(hello)) < 0)
    {
        perror("worker registration");
        close(sock);
        return 1;
    }

    printf("worker: connected to %s:%ld, K=%ld\n",
           server_host, port, max_jobs);
    fflush(stdout);

    char message[BUFFER_SIZE];

    while (!stopping)
    {
        struct pollfd pfd = {
            .fd = sock,
            .events = POLLIN};

        int ready = poll(&pfd, 1, 1000);

        if (ready < 0)
        {
            if (errno == EINTR)
                continue;
            perror("worker poll");
            break;
        }

        if (ready == 0)
            continue;

        if (pfd.revents & (POLLERR | POLLNVAL))
            break;

        if (pfd.revents & (POLLIN | POLLHUP))
        {
            int result = recv_line(sock, message, sizeof(message));

            if (result <= 0)
            {
                if (result < 0 && errno == EINTR)
                    continue;

                printf("worker: server disconnected\n");
                break;
            }

            if (strncmp(message, "JOB ", 4) == 0)
            {
                if (handle_job(message, sock) < 0 && !stopping)
                {
                    fprintf(stderr, "worker: job execution failed\n");
                    break;
                }
            }
            else
            {
                printf("worker: unknown message: %s\n", message);
            }
        }
    }

    close(sock);

    printf("worker: stopped\n");
    return 0;
}