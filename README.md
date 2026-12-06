# Concurrent Fetch-on-Miss Cache

A multithreaded cache simulator developed in C for CSC 139
(Operating Systems) at Sacramento State, Fall 2026.

The project focuses on thread synchronization, concurrent cache
operations, memory management, and efficient backing-store access.

## Project Overview

The system manages variable-sized objects in a fixed-size memory
pool. Multiple client threads can perform GET and PUT requests
while sharing the same cache.

The main challenge is handling concurrent requests without race
conditions, unnecessary duplicate fetches, or blocking all client
threads during slow backing-store operations.

## My Contribution

My submitted implementation in cache.c includes:

- Cache initialization, shutdown, and destruction.
- Thread synchronization using mutexes and condition variables.
- GET and PUT request handling.
- In-flight fetch tracking and request coalescing.
- Concurrent fetch throttling.
- Request admission ordering.
- Reference counting for in-flight records.
- Shutdown coordination and resource cleanup.

The instructor provided the driver, trace parser, memory pool,
hash index, backing-store simulator, eviction helpers, headers,
Makefile, and testing framework.

## System Architecture

```text
           Multiple Client Threads
                     |
              GET / PUT Requests
                     |
              Cache Controller
                     |
          Mutex + Condition Variables
           /         |          \
      Hash Index  In-flight   Memory Pool
                  Fetch List
                     |
              Release Cache Lock
                     |
               Backing Store
                     |
             Reacquire Cache Lock
                     |
             Update and Wake Threads
```

## Engineering Design Decisions

### Lock Management

A shared mutex protects cache metadata and shared resources.
The mutex is released before performing slow backing-store
operations and reacquired when updating the cache.

This allows other requests to proceed during a fetch while
keeping shared-state modifications synchronized.

### Cache Stampede Prevention

When multiple threads request the same missing key, the first
thread creates an in-flight record and starts the fetch.

Other threads wait on a condition variable instead of issuing
duplicate fetches. This reduces unnecessary backing-store work.

### Fetch Throttling

An active-fetch counter limits the number of simultaneous
backing-store requests.

Threads wait on a condition variable when the configured
fetch limit has been reached.

### Reference Counting

In-flight records use reference counting to prevent their
memory and condition variables from being destroyed while
other threads are still using them.

### Memory Management

The provided allocator supports first-fit and best-fit
allocation policies.

The provided eviction helpers support FIFO and Clock policies.
FIFO selects entries by insertion order, while Clock gives
recently accessed entries a second chance.

## Repository Structure

```text
cache.c          Cache synchronization and request handling
cachelab.h       Shared structures and declarations
main.c           Multithreaded program driver
backing.c        Backing-store simulation
pool.c           Memory pool allocator
index.c          Hash index and policy management
trace.c          Trace processing
Makefile         Build and testing commands
test_tr/         Test workloads
tests/           Automated test framework
```

## System Requirements

- Linux
- GCC compiler
- GNU Make
- Python 3
- POSIX threads

The current driver uses pthread barrier functions that are
not natively supported on macOS. Linux is the supported
build and testing environment.

## Build Instructions

```bash
make clean
make
```

## Example Usage

```bash
./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
```

This example uses a 1024-byte memory pool, four client threads,
a maximum of two simultaneous fetches, first-fit allocation,
and Clock eviction.

## Testing and Verification

Run the standard test suite:

```bash
make test
```

Run the stress test suite:

```bash
make test-stress
```

### Test Results

The submitted implementation passed the standard tests on Linux.
It also passed three consecutive stress test runs on the
university Linux server during project development.

```text
All P3 cache concurrency checks passed (standard mode).

STRESS TEST 1
All P3 cache concurrency checks passed (stress mode).

STRESS TEST 2
All P3 cache concurrency checks passed (stress mode).

STRESS TEST 3
All P3 cache concurrency checks passed (stress mode).
```

The project received full marks in CSC 139.

## Concrete Evidence

Selected events from a Linux stampede test:

```text
FETCH_START req=0 client=1 key=A active=1/2
COALESCED_WAIT req=1 client=3 key=A
COALESCED_WAIT req=2 client=0 key=A
COALESCED_WAIT req=3 client=2 key=A
FETCH_DONE req=0 client=1 key=A size=200
```

Three additional requests waited for the existing fetch of
key A instead of starting duplicate fetches.

## Technical Challenges and Edge Cases

One important edge case occurs when multiple threads request
the same missing object simultaneously.

The implementation addresses this by creating an in-flight
record before releasing the cache mutex, using condition
variables to coordinate waiting threads, and maintaining
reference counts to safely release the record.

Another challenge is shutting down the cache while threads
are waiting or performing backing-store operations.

The shutdown implementation broadcasts to waiting threads
and checks the shutdown state before inserting fetched objects.

## Limitations and Future Improvements

- Add native macOS compatibility.
- Measure lock contention under larger workloads.
- Replace linear in-flight searches with a hash-based structure.
- Explore fine-grained locking for improved scalability.
- Perform additional memory and race-detection testing.

The project is an educational cache simulator rather than
a production storage system.

## Attribution

Student: Darshil Vekariya

Course: CSC 139 - Operating Systems

University: California State University, Sacramento

Semester: Fall 2026

Instructor: Professor Daryl Posnett

The course scaffold, supporting components, and testing
framework were provided by the instructor. My submitted
implementation is contained in cache.c.

Published with the instructor's explicit permission for
the engineering portfolio assignment.
