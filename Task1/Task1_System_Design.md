# Realtime Chat Architecture — Focused Guide

## Table of Contents

1. [Introduction & Architecture Overview](#1-introduction--architecture-overview)
2. [Core Concepts & Terminology](#2-core-concepts--terminology)
3. [One-on-One Messaging (Foundation)](#3-one-on-one-messaging-foundation)
4. [Group Chat (Fan-Out)](#4-group-chat-fan-out)
5. [Media Sharing (Images & Files)](#5-media-sharing-images--files)
6. [Editing & Deleting Messages](#6-editing--deleting-messages)
7. [User Presence (Online/Offline)](#7-user-presence-onlineoffline)
8. [Read Receipts (Sent, Delivered, Read)](#8-read-receipts-sent-delivered-read)
9. [Push Notifications (Offline Handling)](#9-push-notifications-offline-handling)
10. [Message Search (History)](#10-message-search-history)
11. [Database Schema Design](#11-database-schema-design)
12. [API Design (REST + WebSocket)](#12-api-design-rest--websocket)
13. [Scaling & Fault Tolerance](#13-scaling--fault-tolerance)
14. [Security & Encryption](#14-security--encryption)
15. [Summary](#15-summary)
16. [Technology Choices — Rationale](#16-technology-choices--rationale)
17. [Golang — Why it fits this system](#17-golang--why-it-fits-this-system)
18. [Horizontal Scaling Techniques (system-wide)](#18-horizontal-scaling-techniques-system-wide)
19. [Consistency & Delivery Guarantees](#19-consistency--delivery-guarantees)
20. [Updated Summary](#20-updated-summary)

---

## 1. Introduction & Architecture Overview

This guide explains how a real-time chat system works — the kind used in apps like WhatsApp or Slack.  
It breaks down the main parts of the system, how messages move through it, the technologies involved,  
and what’s required to keep everything fast, reliable, and scalable.

## Goals

### **Real-time**
The system must deliver messages fast enough to feel like a live conversation, ideally in under a second.  
This demands low-latency communication, efficient routing, and minimal processing delays.

### **Durable**
No message should ever be lost, even if servers fail, networks break, or processes crash.  
Every message needs to be safely stored so users can always recover their history.

### **Scalable**
The architecture should smoothly handle growth from thousands to millions of concurrent users.  
It must support heavy traffic spikes and large group fan-out without slowing down.

### **Maintainable**
Each part of the system should have a clear, well-defined responsibility.  
This makes the platform easier to extend, debug, and operate without introducing unexpected issues.


![System Diagram 1](assets/System-HighLevel-Architecture-01.png)

![System Diagram 2](assets/System-HighLevel-Architecture-02.png)


### High-Level Architecture 

```mermaid
graph TD
    Client["Client App (Mobile/Web)"] -->|HTTPS/WSS| LB[Load Balancer]
    LB --> Gateway[API Gateway]
    
    subgraph "Real-time Layer"
        Gateway -->|WebSocket| ConnSvc[Connection Service]
        ConnSvc <--> Redis[("Redis: presence & routing")]
    end
    
    subgraph "Core Business Logic"
        Gateway -->|gRPC| ChatSvc[Chat Service]
        Gateway -->|gRPC| GroupSvc[Group Service]
        Gateway -->|gRPC| PresenceSvc[Presence Service]
        Gateway -->|gRPC| NotificationSvc[Notification Service]
    end
    
    subgraph "Asynchronous Processing"
        ChatSvc --> Kafka["Kafka: Message Broker"]
        Kafka --> HistoryWorker[History & Search Sync]
        Kafka --> FanoutWorkers[Fanout Workers]
    end
    
    subgraph "Data Storage"
        ChatSvc --> Cassandra[("Cassandra: Messages")]
        GroupSvc --> Postgres[("Postgres: Metadata")]
        PresenceSvc --> RedisCache[("Redis: Presence")]
        SearchSvc --> Elastic[ElasticSearch]
    end
```

---

## 2. Core Concepts & Terminology

- **WebSocket:**  
  A long-lived, two-way connection between the client and server. It allows messages and events to move instantly in both directions without repeatedly reopening connections.

- **Connection Service (ConnSvc):**  
  The component that maintains all active WebSocket connections. It authenticates users when they connect and tracks which server node each user is attached to so messages can be routed correctly.

- **Chat Service:**  
  The central logic that processes chat messages. It validates permissions, assigns message IDs, saves messages to storage, and forwards them into the event pipeline for delivery.

- **Kafka:**  
  A durable, ordered event log used to buffer and distribute messages. It decouples message ingestion from delivery and storage, improving system scalability and reliability.

- **Cassandra:**  
  A database optimized for extremely fast, high-volume writes. It stores chat history efficiently and handles massive append-heavy workloads without slowing down.

- **Redis:**  
  An in-memory data store used for operations that require very low latency—such as tracking online/offline presence, storing active session data, and mapping users to their WebSocket connection nodes.

---

## 3. One-on-One Messaging (Foundation)

### Flow (Sender -> Receiver)

1. The client starts by opening a WebSocket connection to one of the Connection Service nodes.

2. When the user sends a message, the client sends a `send_message` frame over the open WebSocket to the Connection Service.

3. The Connection Service performs a quick auth check and immediately sends back an acknowledgement (**single tick**) so the sender knows the message was received.

4. The Connection Service then forwards the raw message payload into Kafka by publishing it to the `chat-ingress` topic.

5. The Chat Service consumes this event from Kafka, generates a unique `message_id` (TimeUUID), verifies that the sender has permission to send the message, and stores the message in Cassandra.

6. Next, the Chat Service checks Redis to see which connection node the recipient is currently connected to.

   - **If the user is online:** the Chat Service forwards the message to that specific Connection Service node (via gRPC or internal pub/sub).
   - **If the user is offline:** the Chat Service pushes a notification event into Kafka and marks the message as “pending delivery.”

7. Finally, the recipient’s Connection Service node sends the message down their WebSocket connection.  
   When the client receives it, it sends back a delivery acknowledgement, which is used to update the sender’s message status (**double tick**).

![System Diagram 3](assets/OneOnOneMessaging-Flow.png)

### Diagram

```mermaid
sequenceDiagram
    participant A as User A
    participant Conn as ConnSvc
    participant Kafka
    participant Chat as ChatSvc
    participant Redis
    participant B as User B

    A->>Conn: WS send_message
    Conn-->>A: Ack (single tick)
    Conn->>Kafka: Publish envelope
    Kafka->>Chat: Consume
    Chat->>Chat: Persist to Cassandra
    Chat->>Redis: Lookup user B
    alt B online
        Redis-->>Chat: node-5
        Chat->>Conn: Publish to node-5
        Conn->>B: WS deliver
        B-->>Conn: Ack delivery
        Conn->>A: Update status (double tick)
    else B offline
        Redis-->>Chat: not found
        Chat->>Kafka: push-notification event
    end
```

---
## 4. Group Chat (Fan-Out)

### The Problem

In a group chat, one message isn’t delivered to just one person — it may need to go to hundreds or even thousands of users.  
This creates a **fan-out problem**, where a single incoming message must be expanded into many outgoing deliveries.  
If this step isn’t handled efficiently, large groups can overload the system and slow down message ingestion for everyone else.

### How We Handle It

- **Small groups (under 100 members):**  
  The Chat Service sends messages directly to each member. It looks up every user’s active connection node in Redis and forwards the message to that node.

- **Large groups (1,000+ members):**  
  Instead of sending the message individually right away, the Chat Service creates a *fan-out job* and pushes it to Kafka.  
  A pool of Fanout Workers then reads the job, splits the member list into smaller chunks, and processes them in parallel.

- **Maintaining message order:**  
  Kafka partitions are keyed by `chat_id`, which ensures that all messages in the same group are processed in the correct order.

### Fan-Out Flow (Step by Step)

1. The sender's message is published to Kafka.
2. The Chat Service reads the message, stores it, and creates a fan-out job if it's a group chat.
3. Fanout Workers pull the job, fetch the group’s member list from Postgres/Group Service, break it into chunks, check each user’s online node in Redis, and send messages to the correct Connection Service nodes.
4. Users who are offline don’t get immediate delivery — instead, a push notification is generated through the Notification Service.

![System Diagram 4](assets/Group-Chat-Flow.png)

### Diagram

```mermaid
graph TD
    Sender[User A] -->|Msg to Group| Kafka["Kafka: Chat Ingress"]
    Kafka --> ChatSvc[Chat Service]
    ChatSvc -->|1. Persist| Cassandra[("Cassandra")]
    ChatSvc -->|2. Publish Job| KafkaFanout["Kafka: Fanout Jobs"]
    
    KafkaFanout --> Worker1[Fanout Worker 1]
    KafkaFanout --> Worker2[Fanout Worker 2]
    
    subgraph "Parallel Processing"
    Worker1 -->|Fetch Members| Redis
    Worker2 -->|Fetch Members| Redis
    Worker1 -->|Push to Node 1,2| ConnSvc
    Worker2 -->|Push to Node 3,4| ConnSvc
    end
    
    ConnSvc --> UserB
    ConnSvc --> UserC
    ConnSvc --> UserD
```

---

## 5. Media Sharing (Images & Files)

Sending large files directly over WebSocket isn’t efficient — it would slow down real-time messaging for everyone.  
To avoid this, media uploads are handled through a separate, optimized flow.

### How the Upload Flow Works

1. The client asks the Media Service (via a REST API call) for permission to upload a file.
2. The Media Service responds with a **pre-signed S3 URL**, which allows the client to upload directly to storage without going through our servers.
3. The client uploads the file straight to S3 using that URL.
4. Once the upload succeeds, the client sends a small WebSocket message with details about the file — things like the file URL, its type, and its size.
5. From this point on, the message goes through the standard processing pipeline: it gets stored and delivered to other users just like any normal chat message.

> **Note:** Thumbnail generation, virus scanning, or any additional processing is handled asynchronously after the upload completes.


![System Diagram 5](assets/Media-Sharing-Flow.png)

### Diagram

```mermaid
sequenceDiagram
    participant User
    participant MediaSvc
    participant S3
    participant ChatSvc
    
    User->>MediaSvc: POST /upload (request URL)
    MediaSvc-->>User: Return Pre-signed URL
    User->>S3: PUT /image.png (Direct Upload)
    S3-->>User: 200 OK
    User->>ChatSvc: WS Send Message (type=image, url=...)
    ChatSvc->>ChatSvc: Persist & Fanout
```

---

## 6. Editing & Deleting Messages

Editing and deleting messages in a real-time chat system needs to be fast and efficient, without causing heavy load on the database. Here's how it works:

- **Soft deletes (tombstones):**  
  Instead of physically removing a message from the database — which is slow and expensive in an append-only system like Cassandra — we mark the message as deleted by writing a “tombstone” flag. This lets clients know the message was removed without impacting database performance.

- **Editing messages:**  
  When a user edits a message, we either store a new “edit event” or update the message metadata. An `edit_event` is then sent out so all connected clients can update the message in their view.

- **How updates are delivered:**  
  The Chat Service publishes edit or delete events to Kafka. Fanout Workers listen to these events and forward them to all online clients. Each client then updates its local copy of the message to match the new state.

---

## 7. User Presence (Online/Offline)

A real-time chat system needs to know which users are online, offline, or actively typing. This is handled through lightweight signals rather than heavy database writes.

- **Heartbeats:**  
  The client sends a small “heartbeat” message every 30 seconds or so.  
  When the Connection Service receives this heartbeat, it updates Redis with two pieces of information:
  - `user:{id}:node` → which server node the user is connected to  
  - `user:{id}:last_seen` → a timestamp with a short TTL  

- **Automatic offline detection:**  
  If a user stops sending heartbeats — for example, they close the app or lose network — the Redis keys eventually expire.  
  Once the TTL runs out, the system automatically marks the user as offline.

- **Typing indicators:**  
  When a user starts typing, the client sends a quick “typing” event.  
  These events are **not stored** anywhere; they’re simply forwarded in real time through Redis Pub/Sub or directly through the Connection Service.  
  Since typing status is short-lived, there's no reason to persist it.

---

## 8. Read Receipts (Sent, Delivered, Read)

Read receipts help users understand what happened to their message. The system follows a simple state progression:

- **Sent:**  
  The server has safely stored the message.  
  This is shown as a single tick.

- **Delivered:**  
  The recipient’s device has received the message over WebSocket.  
  This is shown as a double tick.

- **Read:**  
  The recipient has opened the chat and viewed the message.  
  This is shown as blue ticks.

### How It Works Behind the Scenes

When the recipient’s client receives or reads a message, it sends back an acknowledgment.  
The Connection Service forwards these acknowledgments into Kafka, where the Chat Service picks them up, updates Cassandra in an idempotent way, and notifies the sender’s node so the UI can update the message status.

![System Diagram 6](assets/Read-Receipts-Flow.png)

### Diagram

```mermaid
sequenceDiagram
    participant Sender
    participant Server
    participant Receiver
    
    Sender->>Server: Msg Sent
    Server-->>Sender: Ack (Single Tick)
    Server->>Receiver: Deliver Msg
    Receiver-->>Server: Ack Delivery
    Server-->>Sender: Status Update (Double Tick)
    Receiver->>Receiver: Open Chat
    Receiver-->>Server: Ack Read
    Server-->>Sender: Status Update (Blue Tick)
```

---

## 9. Push Notifications (Offline Handling)

When a user is offline, they don’t have an active WebSocket connection. The system detects this through Redis, and instead of attempting a real-time delivery, it triggers a push notification flow.

### How Offline Delivery Works

1. If Redis shows that the recipient has no active connection, the Chat Service sends a `push-notification` event to Kafka.
2. The Notification Service reads this event, looks up the user’s device tokens in Postgres, and then sends a push notification through FCM (Android) or APNs (iOS).
3. To prevent spamming users, the system applies rate limiting and batching.  
   For example, if multiple messages arrive in a short period, they are combined into a single, concise notification.

---

## 10. Message Search (History)

Searching through message history requires two different storage systems because each one excels at a different job.

- **Cassandra:**  
  Great for quickly pulling recent messages or fetching chat history in order.  
  However, it’s not designed for full-text search (e.g., “find messages containing the word ‘pizza’”).

- **ElasticSearch:**  
  Ideal for full-text search.  
  Messages are copied from Cassandra into ElasticSearch using a CDC pipeline (via Kafka Connect or a custom sync service).  
  When a user performs a search, ElasticSearch returns matching message IDs, and the full message details are then fetched from Cassandra.

This combination gives you both fast chat history retrieval and powerful text search without compromising performance.

---

## 11. Database Schema Design

A real-time chat system typically uses multiple databases, with each one serving a specific purpose.  
Below is how Cassandra, Postgres, and Redis work together to store different types of data.

---

### Cassandra — Message Storage

Cassandra is used to store chat messages because it handles extremely high write throughput and scales horizontally with ease.

```sql
CREATE TABLE messages (
  chat_id uuid,
  bucket int,
  message_id timeuuid,
  sender_id uuid,
  content text,
  media_url text,
  status text,
  PRIMARY KEY ((chat_id, bucket), message_id)
) WITH CLUSTERING ORDER BY (message_id DESC);
```

Messages are partitioned using a combination of:

- **chat_id** — identifies the conversation  
- **bucket** — a time-based bucket (for example: weekly or monthly)

This approach keeps partitions from becoming too large, which helps maintain fast and efficient read performance.

### Postgres — Metadata Storage

Postgres is used for storing relational data—anything that requires structure, consistency, and relationships between tables. It handles this type of information far better than Cassandra or Redis.

Postgres stores:

- **users**  
  Contains user profile details such as `id`, `username`, `phone`, and `created_at`.

- **conversations**  
  Stores information about each chat or group, including the `id`, the conversation `type` (DM or group), a `name` (for groups), and `created_at`.

- **conversation_members**  
  Tracks which users belong to which conversations. It includes `conversation_id`, `user_id`, `role` (admin, member, etc.), and `joined_at`.

Postgres gives strong consistency and transactional guarantees, making user/group management safe and reliable.


### Redis — Hot Store (Real-Time Ephemeral Data)

Redis is used for fast, real-time data that changes frequently and doesn’t need long-term storage.  
Its in-memory design makes it perfect for presence tracking and connection routing.

Redis stores:

- **`user:{id}:node`**  
  Indicates which connection/server node the user is currently connected to.

- **`user:{id}:presence`**  
  A TTL-based key that shows whether the user is online or offline.  
  If the key expires, the user is automatically considered offline.

- **`unread:{user}:{chat}`**  
  A counter that tracks how many unread messages a user has in a particular chat.

Redis provides extremely low-latency reads/writes, which is essential for presence updates and routing messages instantly to online users.


---

## 12. API Design (REST + WebSocket)

### REST

* `POST /auth/login` → JWT + refresh
* `POST /media/upload` → presigned URL
* `GET /chats/{id}/history` → paginated history (Cassandra read)

### WebSocket frames (JSON)

**Client -> Server**:

* `send_message` {chat_id, content, meta}
* `ack_delivery` {message_id}
* `ack_read` {message_id}
* `typing` {chat_id, state}

**Server -> Client**:

* `new_message` {message}
* `message_status` {message_id, status}
* `presence_update` {user_id, status}

---

## 13. Scaling & Fault Tolerance

### Connection Layer

- **Stateless WebSocket Nodes**  
  The connection servers (ConnSvc nodes) are kept stateless.  
  This means any node can handle any user connection because all session-related info  
  (like which user is connected to which node) is stored in Redis, not in memory.

- **How We Scale These Nodes**  
  We scale the connection layer based on two factors:  
  - **Number of active WebSocket connections per node**  
  - **Memory usage**, since each connection consumes RAM

  When either metric crosses a threshold, new nodes are added automatically.

- **Sticky Routing for Better Stability**  
  The load balancer doesn't need strict sticky sessions,  
  but it should keep a user on the same node whenever possible  
  (to avoid unnecessary reconnections).  
  If a node crashes, clients reconnect with a small random delay (jitter) to prevent a spike.

### Kafka

- **Partitioning by `chat_id`**  
  Each chat or conversation is assigned to a specific Kafka partition.  
  This ensures that all messages within the same chat arrive in the exact order  
  they were produced, which is critical for a good messaging experience.

- **High Replication for Safety (≥ 3)**  
  Kafka topics are configured with a replication factor of at least **3**.  
  This means every message is stored on multiple brokers.  
  If one broker goes down, the system continues running without losing data.


### Cassandra

- **Masterless Architecture with Cross-AZ Replication**  
  Cassandra doesn’t rely on a single master node.  
  Every node is equal, which means the system keeps working even if one or more nodes fail.  
  Data is replicated across multiple Availability Zones (AZs), and for critical reads/writes  
  we use **QUORUM** to ensure consistency without sacrificing performance.

- **Time-Bucketed Partitions to Prevent Hotspots**  
  Messages are grouped into time-based buckets (daily/weekly/monthly) inside each chat.  
  This avoids huge partitions forming for busy conversations and keeps reads/writes fast  
  by evenly distributing load across the cluster.


### Fanout

- **Worker Pool for Large-Scale Delivery**  
  A pool of background workers reads fanout jobs from Kafka.  
  Each worker is responsible for taking a batch of users and pushing the message to them.

- **Chunking Large Groups for Speed**  
  For big groups, the member list is split into smaller chunks.  
  These chunks are processed in parallel so one massive group doesn’t slow down the entire system.

This approach ensures fast and efficient message delivery, even when a chat has thousands of members.


### Failure Modes

- **Connection Node Crash**  
  If a connection server (ConnSvc node) goes down, all users connected to it will reconnect automatically.  
  Their old routing entries in Redis will expire, and new ones will be created when they reconnect.  
  In rare cases where a message is retried, idempotency logic ensures duplicates are ignored.

- **Kafka Broker Failure**  
  Kafka is built to be fault-tolerant.  
  If one broker fails, the remaining brokers continue serving the partitions.  
  Producers and consumers automatically retry without losing data.

- **Cassandra Node Failure**  
  Cassandra’s masterless design allows other replicas to continue serving reads and writes.  
  As long as the consistency level (like QUORUM) is met, the system stays fully operational.

---

## 14. Security & Encryption

- **Transport Security (TLS 1.3)**  
  All WebSocket and REST traffic is encrypted using TLS 1.3.  
  This protects messages and user data from being intercepted during transmission.

- **Strong Authentication with JWT**  
  Users authenticate using JSON Web Tokens (JWT).  
  WebSocket connections use short-lived tokens for security,  
  and token refresh happens through a secure REST endpoint.

- **Optional End-to-End Encryption (E2EE)**  
  If required, messages can be encrypted on the client before being sent.  
  The server only sees encrypted data and simply routes it.  
  This provides maximum privacy—but disables server-side features like search.

- **Rate Limiting and Access Control (ABAC)**  
  To prevent abuse, rate limits are applied to actions like sending messages or creating groups.  
  Attribute-Based Access Control ensures only authorized users can perform sensitive operations  
  (e.g., large fanouts, admin actions).

These measures ensure the chat system stays secure, private, and resilient against common attacks.

---

## 15. Summary

This cleaned guide contains the essential realtime chat architecture: connection handling, durable ingestion, fanout strategies, presence, offline handling, search, storage choices, and operational failure modes. It removes unrelated topics and focuses on what you need to design, implement, and explain for a realtime chat system at scale.

## 16. Technology Choices — Rationale

This section explains *why* each technology was selected and how it fits into a large-scale real-time chat system.  
Interviewers expect clear justification, not just usage.

---

### Why WebSocket (vs Alternatives)

- **Simple and widely supported**  
  WebSockets are built into all modern browsers and mobile SDKs.  
  They provide a persistent, bidirectional connection without the complexity of WebRTC.

- **Low-latency, two-way communication**  
  After the initial upgrade, messages travel with almost no overhead.  
  This makes WebSockets ideal for chat messages, read receipts, typing indicators, and presence updates.

- **Easy server-side connection management**  
  Each user maintains a single persistent TCP connection.  
  Combined with Redis (which tracks `user -> node` mappings), routing messages becomes extremely fast and predictable.

- **When WebSocket is *not* the right choice**  
  For real-time audio/video streaming, you’d use WebRTC or an SFU.  
  But for text chat and lightweight events, WebSocket is the correct tool.

---

### Why Kafka

- **Durable message log**  
  Kafka stores every incoming message in a persistent, replicated log, giving you durability and the ability to recover from crashes.

- **High throughput with ordering guarantees**  
  Partitioning messages by `chat_id` ensures each chat has strict ordering while still allowing horizontal scaling across partitions.

- **Replay and CDC-friendly**  
  Kafka’s log structure allows you to:
  - replay messages for debugging or recovery  
  - sync data to ElasticSearch  
  - rebuild caches or search indexes  

These features are essential in a real-time system that must never lose messages.

---

### Why Cassandra vs Postgres vs Redis

- **Cassandra (Message Storage)**  
  Cassandra excels at high-speed, append-only writes across massive datasets.  
  It scales linearly and supports multi-datacenter replication, which makes it perfect for storing billions of chat messages.  
  Time-bucketed partitions keep reads and writes efficient.

- **Postgres (Metadata & Relationships)**  
  Postgres handles relational data—users, groups, memberships—where consistency matters.  
  You need transactions, foreign keys, and indexing, none of which Cassandra is good at.

- **Redis (Real-Time Ephemeral State)**  
  Redis is the best option for:
  - presence  
  - routing (`user -> node`)  
  - unread counters  
  - ephemeral events  

  Its in-memory speed makes it perfect for sub-millisecond lookups.

---

### Summary of Choices

Each component is chosen for the job it does best:

- **Redis** → real-time ephemeral data  
- **Postgres** → structured metadata  
- **Cassandra** → heavy write, long-term message storage  
- **Kafka** → durable ingestion pipeline with ordering and replay  

Together, they form a backend that is scalable, fault-tolerant, and optimized for real-time messaging.

---

## 17. Golang — Why It Fits This System

This section explains exactly why Go is a strong choice for building a large-scale real-time chat backend.  
These points are direct, practical, and tailored for system-design interviews.

---

### Concurrency Model & WebSockets

- **Goroutines enable massive concurrency**  
  Go’s goroutines are extremely lightweight compared to OS threads.  
  This allows the system to handle **tens or even hundreds of thousands** of active WebSocket connections on a single machine.

- **Efficient networking under the hood**  
  Go uses non-blocking I/O and automatically manages epoll/kqueue behind the scenes.  
  This makes it ideal for long-lived TCP connections like WebSockets.

---

### Memory Footprint per Goroutine

- **Tiny, dynamic stacks**  
  Goroutines start with just a few KB of memory.  
  Their stack grows only when needed and is pooled efficiently by the runtime.

- **High density per machine**  
  Because of the small memory footprint, it’s realistic to run **hundreds of thousands of goroutines per GB of RAM**,  
  which is perfect for connection-heavy systems like chat servers.

---

### Great Fit for High Fan-Out Workloads

- **Easy parallelism**  
  Goroutines, channels, and worker pools make tasks like message fan-out simple and fast.  
  This works perfectly for components like ChatSvc and FanoutWorkers.

- **Battle-tested libraries**  
  Go has stable, production-grade libraries for:  
  - gRPC  
  - Protocol Buffers  
  - WebSockets (e.g., gorilla/websocket)  
  - net/http  

  This reduces risk and increases development speed.

---

### Deployment & Operations

- **Static binaries**  
  Go compiles into a single statically linked binary.  
  Shipping services becomes as simple as copying one file into a container.

- **Strong observability tooling**  
  Go integrates smoothly with:  
  - Prometheus for metrics  
  - OpenTelemetry/Jaeger for tracing  
  - pprof for CPU/memory profiling  

  These are essential in diagnosing performance bottlenecks in real-time systems.

---

### Summary

Go’s concurrency model, low memory usage, strong network performance, and excellent operations tooling  
make it a near-perfect match for real-time backends.  
It naturally fits workloads with:

- huge numbers of connections  
- steady network I/O  
- moderate CPU work  
- strict operational requirements  

In short: **Go does exactly what a real-time messaging system needs.**

---

## 18. Horizontal Scaling Techniques (System-Wide)

This section explains how the entire chat platform scales—not just individual services.  
The goal is to handle millions of users smoothly, even during peak load.

---

### WebSocket / Connection Layer

- **Stateless connection nodes with shared routing**  
  Connection servers (ConnSvc) stay completely stateless.  
  All routing info (`user_id -> node_id`) lives in Redis, which means any node can push messages to any user.

- **Autoscaling based on real usage**  
  We scale WebSocket nodes using two primary signals:  
  - Number of active connections  
  - Memory consumption (since each connection consumes RAM)

  During heavy traffic spikes, new nodes can be pre-warmed in additional AZs to avoid cold-start latency.

- **Connection affinity to reduce churn**  
  Using a layer-4 load balancer or consistent hashing spreads users evenly across nodes.  
  This helps avoid unnecessary reconnections when scaling up or down.

---

### Sharding Strategy

- **Kafka partitions per chat**  
  Messages are partitioned by `chat_id`.  
  This preserves message ordering within a chat while distributing load across many partitions.

- **Cassandra sharded by chat + time bucket**  
  Using `(chat_id, time_bucket)` prevents unbounded partitions and allows older buckets to be pruned or TTL’d.  
  This design keeps both read and write performance consistent at scale.

- **Geographical sharding (user-region affinity)**  
  Users connect to the nearest region to reduce latency.  
  Asynchronous cross-region replication keeps message history available everywhere without impacting real-time performance.

---

### Fan-Out Scaling

- **Chunking and parallel processing**  
  For large groups, the member list is split into manageable chunks.  
  Each chunk is processed by separate FanoutWorkers running in parallel.

- **Backpressure and circuit breaking**  
  If a downstream ConnSvc node becomes overloaded,  
  workers automatically slow down or retry with exponential backoff.  
  This protects the system from cascading failures.

---

### Capacity Planning (Simple Example)

- **1M concurrent users**  
  Each sending ~1 message/minute → **~16,667 messages per second**

- **Kafka throughput**  
  16.7k msg/s at ~1KB each ≈ **17 MB/s total throughput**  
  A medium Kafka cluster with ~50 partitions handles this comfortably.

- **Connection server sizing**  
  If one ConnSvc node supports ~50k live WebSocket connections:  
  - 1,000,000 ÷ 50,000 = **20 connection nodes needed**  
  - Add extra nodes for redundancy and autoscaling buffers.

This approach makes the system predictable, resilient, and capable of handling massive traffic without falling apart.
---

## 19. Consistency & Delivery Guarantees

This section explains how the system ensures messages are delivered reliably, in order, and without duplication—critical requirements for any real-time chat platform.

---

### Delivery Semantics

- **Ingest + Immediate Acknowledgment**  
  When a client sends a message, the Connection Service immediately sends back an acknowledgment.  
  This gives the sender fast feedback (the “single tick”).  
  After that, the message is pushed to Kafka, which acts as the durable entry point to the system.

- **At-Least-Once Delivery**  
  Kafka consumers operate with at-least-once semantics.  
  This means the Chat Service might consume the same message more than once,  
  so everything downstream must be idempotent.

---

### Ordering

- **Per-Chat Strict Ordering**  
  By partitioning Kafka by `chat_id`, all messages for the same chat land in the same partition.  
  Since Kafka guarantees ordering within a partition, messages in the same chat always arrive in the exact order they were produced.

---

### Idempotency & Deduplication

- **Stable Message IDs**  
  Each message gets a unique `message_id` (typically a TimeUUID).  
  All services use this ID to detect duplicates.

- **Idempotent Database Writes**  
  Both Chat Service and History Workers check for an existing `message_id` before inserting.  
  This ensures the same message is never written twice, even if it is processed multiple times.

---

### Exactly-Once vs At-Least-Once

- **Exactly-once end-to-end is impractical**  
  Achieving true exactly-once semantics across distributed systems is expensive and unnecessary.

- **Effective exactly-once at the application level**  
  By using idempotent writes + stable `message_id`,  
  we achieve the same user-visible behavior without the complexity.

---

### Offline Sync

- **Sequence Numbers**  
  Every chat keeps an incrementing `sequence_number` for messages.  
  Clients store the last sequence they received.

- **Automatic Reconciliation**  
  When a client reconnects, it calls:  
  `GET /chats/{id}/sync?after_seq={last_seen}`  
  The server returns all messages and events the client missed.  
  This ensures the chat history remains consistent even after network drops.

---

These mechanisms together guarantee that messages are durable, ordered, deduplicated, and recoverable—exactly what a real-time chat system needs.

---

## 20. Updated Summary

This updated version of the architecture now covers all the areas interviewers expect for a high-scale realtime chat system.

It now includes:

- Clear **technology choice justifications** (WebSocket, Kafka, Cassandra, Redis, Postgres).  
- A dedicated explanation of **why Golang** is an ideal fit for large WebSocket workloads.  
- A consolidated section on **horizontal scaling**, including sharding, fan-out strategies, and capacity planning.  
- A full breakdown of **delivery guarantees and consistency**, covering at-least-once delivery, idempotency, deduplication, ordering, and offline sync.

These additions ensure the design is complete, defensible, and aligned with what top-tier system design evaluations look for in Task 1.

