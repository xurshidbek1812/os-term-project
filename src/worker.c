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

#include "protocol.h"
#include "net.h"

#define BUFFER_SIZE 2048

static volatile sig_atomic_t stopping = 0;

static void handle_signal(int sig)
{
    (void)sig;
    stopping = 1;
}

int main(int argc, char *argv[])
{
    if (argc != 4) {
        fprintf(stderr, "Usage: ./worker <server_ip> <port> <K>\n");
        return 1;
    }

    const char *server_ip = argv[1];
    int port = atoi(argv[2]);
    int max_jobs = atoi(argv[3]);

    if (port < 1 || port > 65535 || max_jobs < 1) {
        fprintf(stderr, "Invalid port or worker capacity\n");
        return 1;
    }

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    int sock = socket(AF_INET, SOCK_STREAM, 0);

    if (sock < 0) {
        perror("socket");
        return 1;
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));

    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);

    if (inet_pton(AF_INET, server_ip, &server_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid server IP address\n");
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&server_addr,
                sizeof(server_addr)) < 0) {
        perror("connect");
        close(sock);
        return 1;
    }

    char hello[64];

    snprintf(hello, sizeof(hello), "HELLO %d\n", max_jobs);

    if (send_all(sock, hello, strlen(hello)) < 0) {
        perror("send");
        close(sock);
        return 1;
    }

    printf("Connected to server %s:%d with capacity %d\n",
           server_ip, port, max_jobs);

    char message[BUFFER_SIZE];

    while (!stopping) {
        int result = recv_line(sock, message, sizeof(message));

        if (result == 0) {
            printf("Server disconnected.\n");
            break;
        }

        if (result < 0) {
            if (errno == EINTR && stopping)
                break;

            perror("recv");
            break;
        }

        printf("Received: %s\n", message);

        /*
         * Job execution and RESULT reporting
         * will be implemented in the next stage.
         */
    }

    close(sock);

    printf("Worker stopped.\n");
    return 0;
}