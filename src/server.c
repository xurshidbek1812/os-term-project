#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <pthread.h>

#include "protocol.h"
#include "net.h"

#define BACKLOG 16

void *handle_client(void *arg)
{
    int client_fd = *(int *)arg;
    free(arg);

    char message[MAX_MESSAGE];

    printf("Client connected.\n");

    while (1)
    {
        int result = recv_line(client_fd, message, sizeof(message));

        if (result <= 0)
            break;

        printf("Received: %s\n", message);

        const char *response = "ERROR NOT_IMPLEMENTED\n";
        send_all(client_fd, response, strlen(response));
    }

    close(client_fd);
    printf("Client disconnected.\n");

    return NULL;
}

int main(int argc, char *argv[])
{
    if (argc != 2) {
        fprintf(stderr, "Usage: ./server <port>\n");
        return 1;
    }

    int port = atoi(argv[1]);

    if (port < 1 || port > 65535) {
        fprintf(stderr, "Invalid port\n");
        return 1;
    }

    int server_fd;
    struct sockaddr_in server_addr;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);

    if (server_fd < 0)
    {
        perror("socket");
        return 1;
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR,
               &opt, sizeof(opt));

    memset(&server_addr, 0, sizeof(server_addr));

    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr *)&server_addr,
             sizeof(server_addr)) < 0)
    {
        perror("bind");
        close(server_fd);
        return 1;
    }

    if (listen(server_fd, BACKLOG) < 0)
    {
        perror("listen");
        close(server_fd);
        return 1;
    }

    printf("Server listening on port %d...\n", port);

    while (1)
    {
        int *client_fd = malloc(sizeof(int));

        if (client_fd == NULL)
            continue;

        *client_fd = accept(server_fd, NULL, NULL);

        if (*client_fd < 0)
        {
            perror("accept");
            free(client_fd);
            continue;
        }

        pthread_t thread;

        if (pthread_create(&thread, NULL, handle_client,
                           client_fd) != 0)
        {
            close(*client_fd);
            free(client_fd);
            continue;
        }

        pthread_detach(thread);
    }

    close(server_fd);
    return 0;
}