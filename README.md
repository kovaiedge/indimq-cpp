# indimq-cpp

A C++17 MQTT 3.1.1 and 5 client, from the [IndiMQ](https://github.com/kovaiedge/IndiMQ) project. It works
with any MQTT broker.

It is a thin layer over [indimq-c](https://github.com/kovaiedge/indimq-c), so both libraries share one
protocol engine and one test suite. On top, it adds C++ types:

- RAII subscriptions;
- `std::future` for acknowledgements;
- `std::function` handlers;
- exceptions for errors;
- subscription queues with size limits.

```cpp
#include "indimq/client.hpp"

indimq::Options o;
o.url = "mqtt://localhost:1883";
o.client_id = "sensor-1";
indimq::Client client(o);
client.connect();                                                   // throws indimq::Error

auto sub = client.subscribe("plant/+/temperature", indimq::QoS::AtLeastOnce);
client.publish("plant/line1/temperature", "21.5", {indimq::QoS::AtLeastOnce}).get();   // waits for PUBACK

while (auto m = sub.recv(std::chrono::seconds(5)))
    std::cout << m->topic << " = " << m->payload << "\n";
```

## Build

```sh
cmake -S . -B build && cmake --build build
```

CMake needs the indimq-c core, and looks for it in this order:

1. `-DINDIMQ_C_SOURCE_DIR=/path/to/indimq-c`, a local checkout, used as a subproject.
2. An installed `indimq-c` CMake package.
3. A download of the pinned release with FetchContent (`INDIMQ_C_GIT_REPOSITORY`, `INDIMQ_C_GIT_TAG`).

To use the library in your own CMake project:

```cmake
add_subdirectory(indimq-cpp)        # or FetchContent
target_link_libraries(app PRIVATE indimq::cpp)
```

## Features

| | |
| --- | --- |
| **Protocol** | MQTT 3.1.1 and 5: QoS 0/1/2, retained messages, will, MQTT 5 properties and user properties. |
| **Transports** | `mqtt://`, `mqtts://` (OpenSSL; mutual TLS; post-quantum key exchange with OpenSSL 3.5+), `unix://`. |
| **Reconnect** | Backoff with jitter. The client subscribes again when the server lost the session, and resends unacknowledged messages. Messages published while offline wait in an outbox. |
| **Publishing** | `publish()` returns a `std::future<void>`: QoS 0 completes when written, QoS 1 on PUBACK, QoS 2 on PUBCOMP. A refusal throws `indimq::Error`. `publish_async()` does not wait. |
| **Subscriptions** | Queue mode (`recv`) with limits, or handler mode (called on the client thread). Destroying a `Subscription` unsubscribes. |
| **Request/response** | `request()` and `respond()`, over MQTT 5. |
| **Sparkplug B** | `indimq::sparkplug::EdgeNode` (bdSeq, seq, NDEATH will, rebirth) and `Payload::encode/decode`. |
| **MQTT-SN** | `indimq::mqttsn::Client`: topic registration, predefined and short topics, QoS -1 to 2, sleep and wake. |

## Subscriptions and limits

```cpp
auto live   = client.subscribe("plant/+/temperature", QoS::AtMostOnce, Limit::drop_oldest(100));
auto orders = client.subscribe("orders/#", QoS::AtLeastOnce, Limit::block(1000));
auto cmds   = client.subscribe("cmd/#", QoS::AtLeastOnce, [&](const Message& m) { /* client thread */ });
std::cout << live.size() << " waiting, " << live.dropped() << " dropped\n";
```

| Limit | When the queue is full |
| --- | --- |
| `Limit::unbounded()` | Nothing happens; the queue grows. The default; change it with `Options::subscription_limit`. |
| `Limit::drop_oldest(n)` | The oldest queued message is discarded. |
| `Limit::drop_newest(n)` | The new message is discarded. |
| `Limit::block(n)` | The client stops reading from the network until the reader catches up. Nothing is lost, and keep-alive pings continue. |

With `block`, every subscription of that client waits until there is room, so give a consumer that may
block a client of its own.

## Errors and events

Failures throw `indimq::Error`:

- `code()` is an `INDIMQ_ERR_*` value from `indimq/codec.h`.
- `reason()` is the MQTT reason code, when the server refused something.

`on_event` reports connection changes: `Connected` (with `session_present`), `Disconnected`, `Reconnecting`
and `Closed`.

## TLS and post-quantum key exchange

```cpp
o.url = "mqtts://broker.example.com";
o.tls.ca_file = "ca.pem";
o.tls.cert_file = "device.pem";   // mutual TLS
o.tls.key_file = "device.key";
o.tls.key_exchange = indimq::KeyExchange::Hybrid;   // X25519MLKEM768 first; needs OpenSSL 3.5+
```

With `KeyExchange::Default`, OpenSSL 3.5 and later already offer the post-quantum hybrid group.

## Sparkplug B

```cpp
#include "indimq/sparkplug.hpp"
using namespace indimq::sparkplug;

EdgeNodeOptions o;
o.client.url = "mqtt://localhost:1883";
o.group_id = "plant1";
o.edge_node_id = "gateway-7";
o.on_command = [](const Command& c) { /* NCMD (device empty) or DCMD */ };
EdgeNode node(o);
node.connect();
node.birth({metric("Temperature", 21.5), metric("Running", true)});
node.device_birth("pump-1", {metric("Speed", 1450)});      // int → Int32
node.data({metric("Temperature", 21.7)});
```

## MQTT-SN

```cpp
#include "indimq/mqttsn.hpp"

indimq::mqttsn::Options o;
o.host = "10.0.0.1";
o.client_id = "sensor-9";
o.predefined = {{"plant/line1/temperature", 100}};
indimq::mqttsn::Client sn(o);
sn.connect();
sn.publish("plant/line1/pressure", "1.2", 1);
sn.subscribe("cmd/sensor-9/#", 1, [](const indimq::mqttsn::Message& m) { /* ... */ });
indimq::mqttsn::Client::publish_qos_neg1("10.0.0.1", 1884, 100, "21.5");
```

## Tests

The tests start a real IndiMQ broker. Build one from the [IndiMQ repository](https://github.com/kovaiedge/IndiMQ):

```sh
cmake -S . -B build -DINDIMQ_C_SOURCE_DIR=../indimq-c -DCMAKE_CXX_FLAGS="-fsanitize=address,undefined"
cmake --build build
INDIMQ_BIN=/path/to/indimqd ctest --test-dir build --output-on-failure
```

## Limits

- **No WebSocket or QUIC.** Use the Rust or Python clients for those.
- **No MQTT 5 enhanced authentication** (AUTH).
- **The outbox lives in RAM.**

License: MIT OR Apache-2.0.

## Community and support

- **Questions:** [GitHub Discussions](https://github.com/kovaiedge/IndiMQ/discussions/categories/q-a), searchable, so each answer helps the next person.
- **Chat:** [Discord](https://discord.gg/your-invite), with `#help`, `#edge-iot`, `#sparkplug` and `#clients`.
- **Bugs and feature requests:** [issues](https://github.com/kovaiedge/indimq-cpp/issues/new/choose).
- **Security:** security@kovaiedge.io or a private advisory, never a public issue.
- **Contact:** hello@kovaiedge.io; code of conduct reports: conduct@kovaiedge.io.

See [SUPPORT.md](SUPPORT.md) and the [code of conduct](CODE_OF_CONDUCT.md).

## Sponsors

IndiMQ is free and open source. Sponsorship pays for maintenance, CI hardware and release work.
Sponsor through [GitHub Sponsors](https://github.com/sponsors/kovaiedge) or [Open Collective](https://opencollective.com/your-collective)
(invoices for companies). Write to sponsors@kovaiedge.io for anything else. Paid support, SLAs and long-term-support
releases: hello@kovaiedge.io.

<!-- sponsors:start -->
Become the first sponsor: your logo here.
<!-- sponsors:end -->
