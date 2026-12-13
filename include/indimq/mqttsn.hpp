// IndiMQ C++ client: MQTT-SN v1.2 over UDP.
//
//   indimq::mqttsn::Options o;
//   o.host = "10.0.0.1";
//   o.client_id = "sensor-9";
//   indimq::mqttsn::Client sn(o);
//   sn.connect();
//   sn.subscribe("cmd/sensor-9/#", 1, [](const auto& m) { ... });
//   sn.publish("plant/line1/pressure", "1.2", 1);
//
// A background thread receives messages and sends keep-alive pings; calls
// are serialised with it, so the client is safe to use from any thread.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "indimq/client.hpp"

namespace indimq::mqttsn {

struct Message {
    std::string topic, payload;
    int qos = 0;
    bool retain = false;
};

struct Options {
    std::string host = "127.0.0.1";
    std::uint16_t port = 1884;
    std::string client_id;
    std::chrono::seconds keep_alive{60};
    bool clean = true;
    Millis retry{2000};
    int retries = 3;
    std::vector<std::pair<std::string, std::uint16_t>> predefined;  // topic names agreed with the gateway
    std::optional<Will> will;
    bool reconnect = true;  // reconnect + resubscribe when the gateway stops answering
};

class Client {
public:
    explicit Client(Options o);
    ~Client();
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    void connect();
    /// qos 0, 1 or 2 (waits for PUBACK / PUBCOMP).
    void publish(std::string_view topic, std::string_view payload, int qos = 0, bool retain = false);
    /// Handlers run on the client's thread.
    void subscribe(std::string_view filter, int qos, std::function<void(const Message&)> handler);
    void unsubscribe(std::string_view filter);
    /// The gateway buffers messages while asleep; wake() collects them, connect() makes the client active.
    void sleep(std::chrono::seconds duration);
    void wake();
    void disconnect();
    bool is_active() const;

    /// One QoS -1 datagram, no connection (predefined topic id, or a two-character short topic).
    static void publish_qos_neg1(const std::string& host, std::uint16_t port, std::uint16_t topic_id, std::string_view payload);
    static void publish_qos_neg1(const std::string& host, std::uint16_t port, const std::string& short_topic, std::string_view payload);

    struct Impl;  // implementation detail

private:
    std::unique_ptr<Impl> p_;
};

}  // namespace indimq::mqttsn
