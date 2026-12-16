#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#include "protocol.h"
#include "net.h"

int main(int argc, char *argv[])
{
    if (argc < 4) {
        fprintf(stderr,
                "Usage: ./client <host> <port> <verb> [arguments]\n");
        return 1;
    }

    const char *host = argv[1];
    int port = atoi(argv[2]);

    int sock = socket(AF_INET, SOCK_STREAM, 0);

    if (sock < 0) {
        perror("socket");
        return 1;
    }

    struct sockaddr_in server_addr = {0};

    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons(port);

    if (inet_pton(AF_INET, host, &server_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid server address\n");
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&server_addr,
                sizeof(server_addr)) < 0) {
        fprintf(stderr, "cannot connect to %s:%d\n", host, port);
        close(sock);
        return 3;
    }

    char message[MAX_MESSAGE] = {0};

    if (strcmp(argv[3], "submit") == 0) {
        if (argc < 6) {
            fprintf(stderr, "Usage: submit \"command\" timeout [priority]\n");
            close(sock);
            return 1;
        }

        int priority = argc >= 7 ? atoi(argv[6]) : 0;

        snprintf(message, sizeof(message),
                 "SUBMIT %s %s %d\n",
                 argv[5], argv[4], priority);

    } else if (strcmp(argv[3], "status") == 0 ||
               strcmp(argv[3], "cancel") == 0 ||
               strcmp(argv[3], "fetch") == 0) {

        if (argc != 5) {
            fprintf(stderr, "Job ID required\n");
            close(sock);
            return 1;
        }

        snprintf(message, sizeof(message), "%s %s\n",
                 argv[3], argv[4]);

    } else {
        fprintf(stderr, "Unknown command: %s\n", argv[3]);
        close(sock);
        return 1;
    }

    if (send_all(sock, message, strlen(message)) < 0) {
        perror("send");
        close(sock);
        return 1;
    }

    char response[MAX_MESSAGE];

    int result = recv_line(sock, response, sizeof(response));

    if (result > 0)
        printf("%s\n", response);

    close(sock);

    return result > 0 ? 0 : 1;
}