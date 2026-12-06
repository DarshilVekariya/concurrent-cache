#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

#define UNFINISHED(name) do { \
    fprintf(stderr, "TODO cache.c: implement %s\n", name); \
    exit(EXIT_FAILURE); \
} while (0)

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu", ev->req_seq, ev->client_id, victim->key, pool_offset(&cache->pool, victim->payload), victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size, event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO) ? evict_fifo_select(cache) : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu", ev->req_seq, ev->client_id, req->key, pool_offset(&cache->pool, payload), size);
    return 0;
}


/* ---------- Student work: synchronization and in-flight state ---------- */

typedef enum {
    FETCH_ACTIVE,
    FETCH_SUCCESS,
    FETCH_FAILED,
    FETCH_REJECTED,
    FETCH_ABORTED
} fetch_status_t;

struct inflight_record {
    char key[KEY_BUF];
    fetch_status_t status;
    size_t ref_count;
    pthread_cond_t done_cv;
    struct inflight_record *next;
};

struct cache_sync {
    pthread_mutex_t lock;
    pthread_cond_t throttle_cv;
    pthread_cond_t order_cv;
    size_t next_request;
    size_t active_fetches;
    int shutdown;
    struct inflight_record *inflight_head;
};

/* Find a key that is currently being fetched */
static struct inflight_record *find_inflight(cache_sync_t *sync, const char *key) {
    struct inflight_record *cur = sync->inflight_head;

    while (cur != NULL) {
        if (strcmp(cur->key, key) == 0)
            return cur;

        cur = cur->next;
    }

    return NULL;
}

/* Remove a completed fetch from the list */
static void remove_inflight(cache_sync_t *sync, struct inflight_record *record) {
    struct inflight_record **cur = &sync->inflight_head;

    while (*cur != NULL) {
        if (*cur == record) {
            *cur = record->next;
            return;
        }

        cur = &(*cur)->next;
    }
}

/* Free a record when nobody is using it */
static void release_record(struct inflight_record *record) {
    record->ref_count--;

    if (record->ref_count == 0) {
        pthread_cond_destroy(&record->done_cv);
        free(record);
    }
}

/* Let requests enter the cache in trace order.
 * Slow backing fetches still run without holding the cache lock.
 */
static void wait_turn(cache_sync_t *sync, size_t seq) {
    while (seq > sync->next_request && !sync->shutdown) {
        pthread_cond_wait(&sync->order_cv, &sync->lock);
    }
}

static void admit_next(cache_sync_t *sync) {
    sync->next_request++;
    pthread_cond_broadcast(&sync->order_cv);
}

/* ---------- Student work: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches, alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {

    memset(cache, 0, sizeof(*cache));

    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = max_fetches > 0 ? max_fetches : 1;

    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0)
        return -1;

    cache->bucket_count = BUCKET_COUNT;
    cache->hash_buckets = calloc(BUCKET_COUNT, sizeof(cache_entry_t *));

    if (!cache->hash_buckets) {
        pool_destroy(&cache->pool);
        return -1;
    }

    cache->sync = calloc(1, sizeof(cache_sync_t));

    if (!cache->sync) {
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    if (pthread_mutex_init(&cache->sync->lock, NULL) != 0) {
        free(cache->sync);
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    if (pthread_cond_init(&cache->sync->throttle_cv, NULL) != 0) {
        pthread_mutex_destroy(&cache->sync->lock);
        free(cache->sync);
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    if (pthread_cond_init(&cache->sync->order_cv, NULL) != 0) {
        pthread_cond_destroy(&cache->sync->throttle_cv);
        pthread_mutex_destroy(&cache->sync->lock);
        free(cache->sync);
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    return 0;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    wait_turn(sync, ev->req_seq);

    sync->shutdown = 1;
    pthread_cond_broadcast(&sync->order_cv);

    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);

    pthread_cond_broadcast(&sync->throttle_cv);

    struct inflight_record *cur = sync->inflight_head;

    while (cur != NULL) {
        pthread_cond_broadcast(&cur->done_cv);
        cur = cur->next;
    }

    pthread_mutex_unlock(&sync->lock);
}

void cache_destroy(cache_t *cache) {
    cache_sync_t *sync = cache->sync;

    if (sync != NULL) {
        struct inflight_record *cur = sync->inflight_head;

        while (cur != NULL) {
            struct inflight_record *next = cur->next;

            pthread_cond_destroy(&cur->done_cv);
            free(cur);

            cur = next;
        }

        pthread_cond_destroy(&sync->order_cv);
        pthread_cond_destroy(&sync->throttle_cv);
        pthread_mutex_destroy(&sync->lock);

        free(sync);
        cache->sync = NULL;
    }

    pool_destroy(&cache->pool);

    free(cache->hash_buckets);
    cache->hash_buckets = NULL;
}

/* ---------- Student work: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    wait_turn(sync, req->sequence);

    // Stop if the cache is shutting down
    if (sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    // Check if the object is already cached
    cache_entry_t *entry = index_find(cache, req->key);

    if (entry != NULL) {
        entry->reference_bit = 1;
        cache->hits++;

        output_event(ev, "HIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        admit_next(sync);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    // Check whether another thread is fetching this key
    struct inflight_record *record = find_inflight(sync, req->key);

    if (record != NULL) {
        record->ref_count++;

        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        admit_next(sync);

        while (record->status == FETCH_ACTIVE && !sync->shutdown) {
            pthread_cond_wait(&record->done_cv, &sync->lock);
        }

        if (sync->shutdown) {
            output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        } else if (record->status == FETCH_SUCCESS) {
            cache->coalesced_hits++;

            entry = index_find(cache, req->key);

            if (entry != NULL)
                entry->reference_bit = 1;

            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        } else {
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        }

        release_record(record);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    // First thread to miss on this key
    cache->misses++;

    output_event(ev, "MISS req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

    record = calloc(1, sizeof(*record));

    if (record == NULL) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        admit_next(sync);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    if (pthread_cond_init(&record->done_cv, NULL) != 0) {
        free(record);

        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        admit_next(sync);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    strcpy(record->key, req->key);
    record->status = FETCH_ACTIVE;
    record->ref_count = 1;
    record->next = sync->inflight_head;
    sync->inflight_head = record;

    // Let later requests proceed when all fetch slots are busy
    int had_to_wait = sync->active_fetches >= cache->max_fetches;

    if (had_to_wait)
        admit_next(sync);

    // Wait until a backing-store fetch slot is available
    while (sync->active_fetches >= cache->max_fetches && !sync->shutdown) {
        pthread_cond_wait(&sync->throttle_cv, &sync->lock);
    }

    if (sync->shutdown) {
        record->status = FETCH_ABORTED;
        remove_inflight(sync, record);

        pthread_cond_broadcast(&record->done_cv);

        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        release_record(record);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    // Claim a fetch slot
    sync->active_fetches++;
    cache->fetches++;

    if (sync->active_fetches > cache->peak_fetches) {
        cache->peak_fetches = sync->active_fetches;
    }

    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu", ev->req_seq, ev->client_id, req->key, sync->active_fetches, cache->max_fetches);

    if (!had_to_wait)
        admit_next(sync);

    // Release the lock before slow backing-store I/O
    pthread_mutex_unlock(&sync->lock);

    size_t fetched_size = 0;
    int result = backing_fetch(req->key, &fetched_size);

    // Reacquire the lock to update shared cache state
    pthread_mutex_lock(&sync->lock);

    sync->active_fetches--;
    pthread_cond_signal(&sync->throttle_cv);

    remove_inflight(sync, record);

    if (sync->shutdown) {
        record->status = FETCH_ABORTED;

        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

    } else if (result != 0) {
        record->status = FETCH_FAILED;
        cache->fetch_fails++;

        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

    } else {
        output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, fetched_size);

        if (fetched_size == 0 ||
            fetched_size > cache->pool.size - HEADER_SIZE) {

            record->status = FETCH_REJECTED;
            cache->rejects++;

            output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, fetched_size);

        } else {
            if (allocate_and_insert(cache, req, fetched_size, ev) == 0) {
                record->status = FETCH_SUCCESS;

            } else {
                record->status = FETCH_REJECTED;
                cache->rejects++;

                output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, fetched_size);
            }
        }
    }

    // Wake everyone waiting for this key
    pthread_cond_broadcast(&record->done_cv);

    release_record(record);
    pthread_mutex_unlock(&sync->lock);
}

/* ---------- Student work: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    cache_sync_t *sync = cache->sync;

    pthread_mutex_lock(&sync->lock);
    wait_turn(sync, req->sequence);

    int admitted = 0;

    // Wait if another thread is fetching the same key
    while (!sync->shutdown) {
        struct inflight_record *record = find_inflight(sync, req->key);

        if (record == NULL)
            break;

        record->ref_count++;

        if (!admitted) {
            admit_next(sync);
            admitted = 1;
        }

        while (record->status == FETCH_ACTIVE && !sync->shutdown) {
            pthread_cond_wait(&record->done_cv, &sync->lock);
        }

        release_record(record);
    }

    // Stop if shutdown has started
    if (sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

        pthread_mutex_unlock(&sync->lock);
        return;
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);

    // Reject an object that cannot fit in the pool
    if (req->size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;

        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);

        if (!admitted)
            admit_next(sync);

        pthread_mutex_unlock(&sync->lock);
        return;
    }

    // Update an existing object
    cache_entry_t *entry = index_find(cache, req->key);

    if (entry != NULL) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu", ev->req_seq, ev->client_id, req->key, entry->requested_size, req->size);

        index_remove(cache, entry);
        policy_remove(cache, entry);

        cache->occupancy -= entry->requested_size;
        pool_free(&cache->pool, entry->payload, ev);
    }

    // Allocate space and insert the new object
    if (allocate_and_insert(cache, req, req->size, ev) != 0) {
        cache->rejects++;

        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu", ev->req_seq, ev->client_id, req->key, req->size);
    }

    if (!admitted)
        admit_next(sync);

    pthread_mutex_unlock(&sync->lock);
}

