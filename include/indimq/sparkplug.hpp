// IndiMQ C++ client: Sparkplug B payloads and edge nodes.
//
//   indimq::sparkplug::EdgeNodeOptions o;
//   o.client.url = "mqtt://localhost:1883";
//   o.group_id = "plant1";
//   o.edge_node_id = "gateway-7";
//   o.on_command = [](const auto& cmd) { ... };   // NCMD / DCMD
//   indimq::sparkplug::EdgeNode node(o);
//   node.connect();
//   node.birth({metric("Temperature", 21.5), metric("Running", true)});
//   node.data({metric("Temperature", 21.7)});
//
// The node handles bdSeq (NDEATH as the will, rebuilt per CONNECT), the seq
// counter, rebirth on reconnect and on NCMD "Node Control/Rebirth", and never
// queues stale data while offline.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "indimq/client.hpp"

struct indimq_sp_node;

namespace indimq::sparkplug {

enum class DataType : std::uint32_t {
    Int8 = 1, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float, Double, Boolean, String, DateTime, Text, UUID, DataSet, Bytes,
    File, Template
};

/// int64 for signed types, uint64 for unsigned and DateTime, std::string for
/// String / Text / UUID / Bytes / File; monostate = null.
using Value = std::variant<std::monostate, std::int64_t, std::uint64_t, float, double, bool, std::string>;

struct Metric {
    std::string name;
    std::optional<std::uint64_t> alias;
    std::uint64_t timestamp = 0;  // 0 = now when publishing
    DataType type = DataType::Int64;
    Value value;

    template <class T>
    std::optional<T> as() const {
        if (auto* v = std::get_if<T>(&value)) return *v;
        return std::nullopt;
    }
};

Metric metric(std::string name, bool v);
Metric metric(std::string name, double v);
Metric metric(std::string name, float v);
Metric metric(std::string name, std::int64_t v, DataType t = DataType::Int64);
Metric metric(std::string name, int v, DataType t = DataType::Int32);
Metric metric(std::string name, std::uint64_t v, DataType t = DataType::UInt64);
Metric metric(std::string name, std::string v, DataType t = DataType::String);
Metric metric(std::string name, const char* v);

struct Payload {
    std::uint64_t timestamp = 0;
    std::optional<std::uint64_t> seq;
    std::vector<Metric> metrics;

    std::string encode() const;
    static Payload decode(std::string_view bytes);  // throws Error
    const Metric* find(std::string_view name) const;
};

struct Command {
    std::optional<std::string> device;  // nullopt for NCMD
    std::vector<Metric> metrics;
};

struct EdgeNodeOptions {
    Options client;  // url, credentials, tls, keep_alive, reconnect, ...
    std::string group_id, edge_node_id;
    std::function<void(const Command&)> on_command;  // called on the client thread
};

class EdgeNode {
public:
    explicit EdgeNode(EdgeNodeOptions options);
    ~EdgeNode();
    EdgeNode(const EdgeNode&) = delete;
    EdgeNode& operator=(const EdgeNode&) = delete;

    /// Connect, subscribe to NCMD/DCMD and start the client thread.
    void connect();
    /// NBIRTH; the metrics are kept and sent again on every rebirth.
    void birth(const std::vector<Metric>& metrics);
    void data(const std::vector<Metric>& metrics);
    void rebirth();
    void device_birth(const std::string& device_id, const std::vector<Metric>& metrics);
    void device_data(const std::string& device_id, const std::vector<Metric>& metrics);
    void device_death(const std::string& device_id);
    /// Publish NDEATH and disconnect.
    void disconnect();
    std::uint64_t bd_seq() const;
    bool is_born() const;
    indimq_sp_node* native() const { return node_; }

private:
    struct Strings;
    EdgeNodeOptions o_;
    std::unique_ptr<Strings> s_;
    indimq_sp_node* node_ = nullptr;
};

}  // namespace indimq::sparkplug
