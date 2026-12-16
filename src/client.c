#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#include "protocol.h"
#include "net.h"

#define RESPONSE_SIZE 2048

static void usage(const char *program)
{
    fprintf(stderr,
        "Usage:\n"
        "  %s <server-host> <server-port> submit \"<command>\" <timeout> [priority]\n"
        "  %s <server-host> <server-port> status <id>\n"
        "  %s <server-host> <server-port> cancel <id>\n"
        "  %s <server-host> <server-port> fetch <id>\n",
        program, program, program, program);
}

int main(int argc, char *argv[])
{
    if (argc < 4) {
        usage(argv[0]);
        return 1;
    }

    const char *host = argv[1];

    char *end;
    long port = strtol(argv[2], &end, 10);

    if (*argv[2] == '\0' || *end != '\0' ||
        port < 1 || port > 65535) {
        fprintf(stderr, "Invalid server port\n");
        return 1;
    }

    const char *verb = argv[3];

    char request[2048];

    if (strcmp(verb, "submit") == 0) {
        if (argc != 6 && argc != 7) {
            usage(argv[0]);
            return 1;
        }

        char *timeout_end;
        long timeout = strtol(argv[5], &timeout_end, 10);

        if (*argv[5] == '\0' || *timeout_end != '\0' ||
            timeout < 1 || timeout > 2147483647) {
            fprintf(stderr, "Invalid timeout\n");
            return 1;
        }

        long priority = 0;

        if (argc == 7) {
            char *priority_end;
            priority = strtol(argv[6], &priority_end, 10);

            if (*argv[6] == '\0' || *priority_end != '\0' ||
                priority < 0 || priority > 9) {
                fprintf(stderr, "Priority must be between 0 and 9\n");
                return 1;
            }
        }

        snprintf(request, sizeof(request),
                 "SUBMIT %ld %ld %s\n",
                 timeout, priority, argv[4]);

    } else if (strcmp(verb, "status") == 0 ||
               strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {

        if (argc != 5) {
            usage(argv[0]);
            return 1;
        }

        const char *wire_verb;

        if (strcmp(verb, "status") == 0)
            wire_verb = "STATUS";
        else if (strcmp(verb, "cancel") == 0)
            wire_verb = "CANCEL";
        else
            wire_verb = "FETCH";

        snprintf(request, sizeof(request),
                 "%s %s\n", wire_verb, argv[4]);

    } else {
        usage(argv[0]);
        return 1;
    }

    int sock = socket(AF_INET, SOCK_STREAM, 0);

    if (sock < 0) {
        perror("socket");
        return 1;
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));

    server_addr.sin_family = AF_INET;
    server_addr.sin_port = htons((unsigned short)port);

    if (inet_pton(AF_INET, host, &server_addr.sin_addr) != 1) {
        fprintf(stderr, "Invalid server IPv4 address\n");
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&server_addr,
                sizeof(server_addr)) < 0) {
        fprintf(stderr, "client: cannot connect to %s:%ld\n",
                host, port);
        close(sock);
        return 3;
    }

    if (send_all(sock, request, strlen(request)) < 0) {
        perror("send");
        close(sock);
        return 1;
    }

    char response[RESPONSE_SIZE];

    int result = recv_line(sock, response, sizeof(response));

    if (result <= 0) {
        fprintf(stderr, "client: no response from server\n");
        close(sock);
        return 1;
    }

    if (strcmp(verb, "submit") == 0) {
        if (strncmp(response, "OK ", 3) == 0)
            printf("%s\n", response + 3);
        else
            fprintf(stderr, "%s\n", response);
    } else {
        printf("%s\n", response);
    }

    close(sock);
    return 0;
}