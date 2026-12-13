// IndiMQ C++ client: an MQTT 3.1.1 / 5 client for C++17.
//
//   indimq::Options o;
//   o.url = "mqtt://localhost:1883";
//   o.client_id = "sensor-1";
//   indimq::Client client(o);
//   client.connect();
//   auto sub = client.subscribe("plant/#", indimq::QoS::AtLeastOnce);
//   client.publish("plant/line1/temperature", "21.5", {indimq::QoS::AtLeastOnce}).get();
//   while (auto m = sub.recv()) std::cout << m->topic << " = " << m->payload << "\n";
//
// Built on the indimq-c core: reconnect with backoff, resubscribe, resend,
// an outbox for offline messages, MQTT 5 properties, TLS with optional
// post-quantum key exchange. The client runs on its own thread.
#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

struct indimq_client;

namespace indimq {

using namespace std::chrono_literals;
using Millis = std::chrono::milliseconds;

/// Every failure is an Error: `code()` is an INDIMQ_ERR_* value from the C
/// core, `reason()` the MQTT reason code when the server refused something.
class Error : public std::runtime_error {
public:
    Error(int code, std::string what, std::uint8_t reason = 0) : std::runtime_error(std::move(what)), code_(code), reason_(reason) {}
    int code() const noexcept { return code_; }
    std::uint8_t reason() const noexcept { return reason_; }

private:
    int code_;
    std::uint8_t reason_;
};

enum class QoS : std::uint8_t { AtMostOnce = 0, AtLeastOnce = 1, ExactlyOnce = 2 };

using UserProperties = std::vector<std::pair<std::string, std::string>>;

/// A received message (owns its data).
struct Message {
    std::string topic;
    std::string payload;  // bytes; may contain NULs
    QoS qos = QoS::AtMostOnce;
    bool retain = false;
    std::optional<std::string> content_type, response_topic, correlation_data;
    UserProperties user_properties;

    std::optional<std::string> user_property(std::string_view name) const;
};

struct PublishOptions {
    QoS qos = QoS::AtMostOnce;
    bool retain = false;
    std::optional<std::chrono::seconds> message_expiry;
    std::optional<std::string> content_type, response_topic, correlation_data;
    UserProperties user_properties;
};

struct Will {
    std::string topic;
    std::string payload;
    QoS qos = QoS::AtMostOnce;
    bool retain = false;
};

enum class KeyExchange { Default, Classic, Hybrid, PqOnly };

struct Tls {
    std::string ca_file;      // empty: system roots
    std::string cert_file;    // mutual TLS
    std::string key_file;
    std::string server_name;  // empty: URL host
    KeyExchange key_exchange = KeyExchange::Default;  // Default: OpenSSL's (hybrid on OpenSSL 3.5+)
};

/// What a full subscription queue does with the next message.
enum class Overflow {
    DropOldest,  ///< discard the oldest queued message
    DropNewest,  ///< discard the new message
    Block        ///< stop reading from the network until there is room (nothing lost; pings continue)
};

struct Limit {
    std::optional<std::size_t> capacity;  // empty: no limit
    Overflow overflow = Overflow::DropOldest;

    static Limit unbounded() { return {}; }
    static Limit drop_oldest(std::size_t n) { return {n ? n : 1, Overflow::DropOldest}; }
    static Limit drop_newest(std::size_t n) { return {n ? n : 1, Overflow::DropNewest}; }
    static Limit block(std::size_t n) { return {n ? n : 1, Overflow::Block}; }
};

struct Options {
    std::string url = "mqtt://localhost:1883";  // mqtt://, mqtts://, unix://, host:port
    std::string client_id;                      // empty: the server assigns one (MQTT 5)
    std::optional<std::string> username, password;
    int version = 5;  // 5 or 4 (MQTT 3.1.1)
    std::chrono::seconds keep_alive{30};
    bool clean_start = true;
    std::chrono::seconds session_expiry{0};  // MQTT 5
    std::optional<Will> will;
    Tls tls;
    bool reconnect = true;
    Millis reconnect_min{500}, reconnect_max{30000}, connect_timeout{10000};
    std::size_t max_packet_size = 1 << 20;
    std::size_t outbox_size = 1 << 20;  // bytes for queued + unacknowledged publishes
    bool queue_when_offline = true;
    std::uint16_t max_inflight = 64;
    std::uint16_t receive_maximum = 64;
    std::size_t max_subscriptions = 256;
    Limit subscription_limit;  // default for queue subscriptions
};

struct Event {
    enum Type { Connected = 1, Disconnected, Reconnecting, Closed } type;
    bool session_present = false;
    int error = 0;
    std::uint8_t reason = 0;
    std::uint32_t attempt = 0;
    Millis delay{0};
};

using MessageHandler = std::function<void(const Message&)>;
using EventHandler = std::function<void(const Event&)>;

namespace detail {
struct Core;
struct Route;
}  // namespace detail

/// One subscribe call. Move-only; destroying it (or `close()`) unsubscribes,
/// unless another Subscription uses the same filter.
class Subscription {
public:
    Subscription() = default;
    Subscription(Subscription&&) noexcept = default;
    Subscription& operator=(Subscription&&) noexcept;
    ~Subscription();
    Subscription(const Subscription&) = delete;
    Subscription& operator=(const Subscription&) = delete;

    /// Next message (queue subscriptions); nullopt on timeout or when closed.
    std::optional<Message> recv(Millis timeout = Millis::max());
    std::optional<Message> try_recv();
    std::size_t size() const;
    /// Messages discarded because the queue was full.
    std::uint64_t dropped() const;
    const std::string& filter() const;
    void close();
    explicit operator bool() const { return route_ != nullptr; }

private:
    friend class Client;
    Subscription(std::shared_ptr<detail::Core> core, std::shared_ptr<detail::Route> route) : core_(std::move(core)), route_(std::move(route)) {}
    std::shared_ptr<detail::Core> core_;
    std::shared_ptr<detail::Route> route_;
};

class Client {
public:
    explicit Client(Options options);
    ~Client();  // disconnects
    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;
    Client(Client&&) noexcept;
    Client& operator=(Client&&) noexcept;

    /// Connect, wait for CONNACK, start the client thread. Throws Error if the
    /// first attempt fails; afterwards the client reconnects on its own.
    void connect();
    /// Start connecting in the background; messages wait in the outbox.
    void start();
    /// Clean close: the server drops the will.
    void disconnect();
    bool is_connected() const;
    std::string client_id() const;

    /// Completes when written (QoS 0), on PUBACK (1) or PUBCOMP (2); throws Error on refusal.
    std::future<void> publish(std::string_view topic, std::string_view payload, const PublishOptions& o = {});
    /// Hand over without waiting.
    void publish_async(std::string_view topic, std::string_view payload, const PublishOptions& o = {});

    /// Messages arrive in a queue: read with Subscription::recv. `limit` defaults to Options::subscription_limit.
    Subscription subscribe(std::string_view filter, QoS qos = QoS::AtMostOnce, std::optional<Limit> limit = std::nullopt);
    /// Messages go to `handler`, on the client thread (keep it short; you may publish from it).
    Subscription subscribe(std::string_view filter, QoS qos, MessageHandler handler);
    /// MQTT 5 options: no_local, retain_as_published, retain_handling (0-2).
    Subscription subscribe(std::string_view filter, QoS qos, bool no_local, bool retain_as_published, int retain_handling,
                           std::optional<Limit> limit = std::nullopt);

    /// MQTT 5 request/response: publish with response topic + correlation data, wait for the answer.
    Message request(std::string_view topic, std::string_view payload, Millis timeout = 10s);
    /// Answer a request received with a response topic.
    void respond(const Message& request, std::string_view payload, QoS qos = QoS::AtMostOnce);

    void on_event(EventHandler handler);
    /// The underlying C client (indimq/indimq.h), for anything not wrapped here.
    indimq_client* native() const;

private:
    Subscription subscribe_impl(std::string_view filter, std::uint8_t options, MessageHandler handler, std::optional<Limit> limit);
    std::shared_ptr<detail::Core> core_;
};

/// Throw Error for a negative indimq result code.
void check(int rc, const char* what);

}  // namespace indimq
