#ifndef QUEUE_H
#define QUEUE_H

#include <pthread.h>
#include <string.h>

#include "job.h"

typedef struct {
    Job jobs[MAX_JOBS];
    int count;
    pthread_mutex_t mutex;
} JobQueue;

static inline void queue_init(JobQueue *queue)
{
    queue->count = 0;
    pthread_mutex_init(&queue->mutex, NULL);
}

static inline int queue_add(JobQueue *queue, const Job *job)
{
    pthread_mutex_lock(&queue->mutex);

    if (queue->count >= MAX_JOBS) {
        pthread_mutex_unlock(&queue->mutex);
        return -1;
    }

    queue->jobs[queue->count++] = *job;

    pthread_mutex_unlock(&queue->mutex);
    return 0;
}

/* Select the oldest queued job and mark it as running. */
static inline int queue_take_next(JobQueue *queue, Job *selected)
{
    pthread_mutex_lock(&queue->mutex);

    for (int i = 0; i < queue->count; i++) {
        if (queue->jobs[i].state == JOB_QUEUED) {
            queue->jobs[i].state = JOB_RUNNING;
            *selected = queue->jobs[i];

            pthread_mutex_unlock(&queue->mutex);
            return 0;
        }
    }

    pthread_mutex_unlock(&queue->mutex);
    return -1;
}

static inline int queue_find(JobQueue *queue, const char *id)
{
    int result = -1;

    pthread_mutex_lock(&queue->mutex);

    for (int i = 0; i < queue->count; i++) {
        if (strcmp(queue->jobs[i].id, id) == 0) {
            result = i;
            break;
        }
    }

    pthread_mutex_unlock(&queue->mutex);
    return result;
}

#endif