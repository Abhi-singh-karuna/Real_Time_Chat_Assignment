# Realtime Chat 

This repository contains the solution for the Senior Backend Developer coding assignment. The solution is divided into two main tasks:

## Task 1: System Design Architecture

**Goal:** Design a scalable, fault-tolerant backend architecture for a Realtime Chat application (similar to Slack/WhatsApp).

*   **Documentation:** [System Design Document](./Task1/Task1_System_Design.md)
    *   Detailed architecture diagrams.
    *   Database and technology choices (PostgreSQL, Cassandra, Redis, Kafka, WebSocket).
    *   Strategies for scaling, fault tolerance, and consistency.

## Task 2: Golang SDK Implementation

**Goal:** Implement a minimal, clean Golang SDK for a Realtime Chat API, including a demo server and interactive client.

*   **Source Code:** [Task2/](./Task2/)
*   **Documentation:** [SDK Documentation](./Task2/SDK_Documentation.md)
    *   **How to Run:** Step-by-step guide to running the demo server and clients.
    *   **Architecture:** Class diagrams and component explanations.
    *   **Testing:** Instructions for running the test suite.

### Quick Start (Task 2)

To see the SDK in action:

1.  **Start the Server:**
    ```bash
    cd Task2
    go run ./cmd/demo-server -addr :8080 -apikey demo-key
    ```

2.  **Start a Client:**
    ```bash
    cd Task2
    go run ./examples/simple_client -endpoint ws://localhost:8080/realtime -apikey demo-key
    ```
