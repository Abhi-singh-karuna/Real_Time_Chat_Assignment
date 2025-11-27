# Realtime Chat SDK Documentation

This document explains how to run the demo, how to test the SDK, and how the architecture is structured.  
The goal is to make everything simple to understand, easy to run, and practical for real-world use.

---

## 1. How to Run

The project includes a demo server and an interactive client.  
Running both lets you see how the SDK works in real time.


### Prerequisites
- Go 1.20 or higher
- Internet connection (to fetch dependencies)

### Steps

1.  **Start the Demo Server**
    The server acts as a central hub, broadcasting messages to all connected clients.
    ```bash
    cd Task2
    go run ./cmd/demo-server -addr :8080 -apikey demo-key
    ```

2.  **Start the Interactive Client**
    Open a new terminal window. This client connects to the server and allows you to send messages.
    ```bash
    cd Task2
    go run ./examples/simple_client -endpoint ws://localhost:8080/realtime -apikey demo-key
    ```

3.  **Start Additional Clients**
    Open more terminal windows and run the client command again to simulate multiple users.
    ```bash
    go run ./examples/simple_client -endpoint ws://localhost:8080/realtime -apikey demo-key
    ```

4.  **Chat!**
    Type a message in any client terminal and press **Enter**. You will see the message appear instantly in all other connected client terminals.

---

## 2. How to Test

The SDK comes with a full set of tests to make sure everything works as expected and stays reliable as you make changes.

### Running Unit Tests

All tests use Go’s built-in testing framework.  
They cover the most important parts of the SDK, including:

- Setting up a new client
- Sending messages using a mock transport
- Receiving messages using a mock transport
- Handling concurrency without race conditions or deadlocks

To run the full test suite, use:

```bash
cd Task2
go test ./pkg/chat/... -v
```

**Expected Output:**
```text
=== RUN   TestClient_NewClient
--- PASS: TestClient_NewClient (0.00s)
=== RUN   TestClient_SendMessage
--- PASS: TestClient_SendMessage (0.10s)
=== RUN   TestClient_ReceiveMessage
--- PASS: TestClient_ReceiveMessage (0.00s)
PASS
ok      github.com/abhishek/realtime-sdk/pkg/chat       0.577s
```

---

## 3. Architecture

The SDK is built to be modular and easy to test.  
It uses the **Strategy Pattern** for the transport layer, so different network implementations can be swapped in easily,  
and the **Observer Pattern** for event handling, allowing clients to register callbacks for incoming messages.

### High-Level Design

![System Diagram 1](Task2/assets/High-Level-Design.png)


```mermaid
graph TD
    UserApp[Your Application] -->|Calls| Client["SDK Client (Manager)"]
    
    subgraph "SDK Internals"
        Client -->|Uses| Config[Configuration]
        Client -->|Controls| Context[Lifecycle Context]
        
        Client -->|Sends via| SendQueue["Send Queue (Buffer)"]
        SendQueue -->|Processed by| WriteLoop[Write Loop]
        WriteLoop -->|Uses| Transport["Transport (Truck Driver)"]
        
        Transport -->|Receives from| Server((Chat Server))
        Transport -->|Pushes to| ReadLoop[Read Loop]
        ReadLoop -->|Notifies| EventManager[Event Manager]
        
        subgraph "Background Managers"
            ReconnectLoop[Reconnect Manager] -->|Restarts| Transport
            HeartbeatLoop[Heartbeat Manager] -->|Pings| Transport
        end
        
        ReadLoop -->|Errors| ErrorPipeline[Error Pipeline]
        WriteLoop -->|Errors| ErrorPipeline
    end
    
    EventManager -->|Callback| UserApp
    ErrorPipeline -->|Log/Retry| Client
```

### Key Components

1. **Client (`pkg/chat/client.go`)**  
   This is the main piece developers interact with.  
   It handles the entire connection lifecycle, including reconnecting automatically and queuing messages safely.  
   For performance, it uses separate read and write loops so high message volume doesn’t block anything.

2. **Transport Interface (`pkg/chat/transport.go`)**  
   This interface hides the details of the actual network protocol.  
   It lets you swap the real `WSTransport` in production with a lightweight `MockTransport` during testing, without changing any client code.

3. **WSTransport (`internal/transport/ws_transport.go`)**  
   This is the production WebSocket implementation built with `gorilla/websocket`.  
   It handles connection setup, ping/pong heartbeats, and safe concurrent reads and writes.

4. **Demo Server (`cmd/demo-server/main.go`)**  
   A simple broadcast server used for demos and testing.  
   It includes a small optimization: it skips sending a user their own message back.

### Data Flow

1. **Sending**  
   When the client sends a message, `Client.SendMessage` places it into `sendCh`.  
   The `writeLoop` picks it up, passes it to `Transport.Send`, and the message goes out over the network.

2. **Receiving**  
   Incoming messages arrive from the network and are read by `Transport.readPump`.  
   They’re pushed into `msgCh`, and `Client.readLoop` picks them up and forwards them to any registered handlers.

---

## 4. Project Structure

```text
Task2/
├── cmd/
│   └── demo-server/    # Entry point for the broadcast server
├── examples/
│   └── simple_client/  # Interactive CLI client for demonstration
├── internal/
│   └── transport/      # Private implementation details (WebSocket)
├── pkg/
│   └── chat/           # Public SDK API (Client, Config, Interfaces)
└── go.mod              # Module definition
```

---
## 5. Design Decisions

### Why Go?
Go was chosen because its concurrency model (goroutines and channels) is perfect for real-time systems.  
It makes it easy to run thousands of lightweight message pumps and event handlers without fighting the runtime.

### Why WebSocket?
WebSockets give you a long-lived, two-way connection, which is exactly what a real-time chat system needs.  
They avoid the overhead and delay you'd get with HTTP polling, and they’re reliable across browsers and servers.

### Interface-Based Transport
The `Transport` interface separates the client logic from the networking details.  
This gives us two major benefits:

- **Testability:** We can plug in `MockTransport` to test message sending and receiving without any actual network.
- **Flexibility:** If we ever switch to gRPC, TCP, or something else, the client code doesn’t need to change.

### Concurrency Model
- **Fan-Out:** The server assigns a dedicated goroutine to write messages for each client.  
  This ensures one slow or lagging client doesn’t block the rest.
- **Safety:** Shared data (like the list of connected clients or connection state) is protected with mutexes (`sync.Mutex`, `sync.RWMutex`)  
  to avoid race conditions and unpredictable behavior.