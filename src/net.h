#ifndef NET_H
#define NET_H

#include <unistd.h>
#include <errno.h>
#include <stddef.h>

/* Send all bytes, even if send() writes only part of the data. */
static inline int send_all(int fd, const void *buffer, size_t length)
{
    const char *p = buffer;

    while (length > 0)
    {
        ssize_t n = write(fd, p, length);

        if (n < 0)
        {
            if (errno == EINTR)
                continue;
            return -1;
        }

        if (n == 0)
            return -1;

        p += n;
        length -= (size_t)n;
    }

    return 0;
}

/* Receive one newline-terminated message. */
static inline int recv_line(int fd, char *buffer, size_t size)
{
    size_t i = 0;

    if (size < 2)
        return -1;

    while (i < size - 1)
    {
        char c;
        ssize_t n = read(fd, &c, 1);

        if (n == 0)
            return 0;

        if (n < 0)
        {
            if (errno == EINTR)
                continue;
            return -1;
        }

        if (c == '\n')
        {
            buffer[i] = '\0';
            return 1;
        }

        buffer[i++] = c;
    }

    buffer[i] = '\0';
    return -1;
}

/* Receive exactly the requested number of bytes. */
static inline int recv_exact(int fd, void *buffer, size_t length)
{
    char *p = buffer;
    size_t received = 0;

    while (received < length)
    {
        ssize_t n = read(fd, p + received, length - received);

        if (n == 0)
            return 0;

        if (n < 0)
        {
            if (errno == EINTR)
                continue;

            return -1;
        }

        received += (size_t)n;
    }

    return 1;
}

#endif