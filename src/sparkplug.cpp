#include "indimq/sparkplug.hpp"

#include <cstring>

#include "indimq/sparkplug.h"

namespace indimq::sparkplug {

Metric metric(std::string name, bool v) { return {std::move(name), {}, 0, DataType::Boolean, v}; }
Metric metric(std::string name, double v) { return {std::move(name), {}, 0, DataType::Double, v}; }
Metric metric(std::string name, float v) { return {std::move(name), {}, 0, DataType::Float, v}; }
Metric metric(std::string name, std::int64_t v, DataType t) { return {std::move(name), {}, 0, t, v}; }
Metric metric(std::string name, int v, DataType t) { return {std::move(name), {}, 0, t, static_cast<std::int64_t>(v)}; }
Metric metric(std::string name, std::uint64_t v, DataType t) { return {std::move(name), {}, 0, t, v}; }
Metric metric(std::string name, std::string v, DataType t) { return {std::move(name), {}, 0, t, std::move(v)}; }
Metric metric(std::string name, const char* v) { return {std::move(name), {}, 0, DataType::String, std::string(v)}; }

namespace {

indimq_bytes bytes(const std::string& s) { return {reinterpret_cast<const std::uint8_t*>(s.data()), s.size()}; }

/// C view of a C++ metric (points into it).
indimq_sp_metric to_c(const Metric& m) {
    indimq_sp_metric c{};
    c.name = bytes(m.name);
    c.has_alias = m.alias.has_value();
    c.alias = m.alias.value_or(0);
    c.timestamp = m.timestamp;
    c.datatype = static_cast<std::uint32_t>(m.type);
    std::visit(
        [&](const auto& v) {
            using T = std::decay_t<decltype(v)>;
            if constexpr (std::is_same_v<T, std::monostate>) c.is_null = true;
            else if constexpr (std::is_same_v<T, std::int64_t>) c.v.i = v;
            else if constexpr (std::is_same_v<T, std::uint64_t>) c.v.u = v;
            else if constexpr (std::is_same_v<T, float>) c.v.f = v;
            else if constexpr (std::is_same_v<T, double>) c.v.d = v;
            else if constexpr (std::is_same_v<T, bool>) c.v.b = v;
            else c.v.s = bytes(v);
        },
        m.value);
    return c;
}

std::vector<indimq_sp_metric> to_c(const std::vector<Metric>& ms) {
    std::vector<indimq_sp_metric> out;
    out.reserve(ms.size());
    for (const auto& m : ms) out.push_back(to_c(m));
    return out;
}

Metric from_c(const indimq_sp_metric& c) {
    Metric m;
    m.name.assign(reinterpret_cast<const char*>(c.name.data), c.name.len);
    if (c.has_alias) m.alias = c.alias;
    m.timestamp = c.timestamp;
    m.type = static_cast<DataType>(c.datatype);
    if (c.is_null) return m;
    switch (c.datatype) {
    case INDIMQ_SP_INT8: case INDIMQ_SP_INT16: case INDIMQ_SP_INT32: case INDIMQ_SP_INT64: m.value = c.v.i; break;
    case INDIMQ_SP_UINT8: case INDIMQ_SP_UINT16: case INDIMQ_SP_UINT32: case INDIMQ_SP_UINT64: case INDIMQ_SP_DATETIME: m.value = c.v.u; break;
    case INDIMQ_SP_FLOAT: m.value = c.v.f; break;
    case INDIMQ_SP_DOUBLE: m.value = c.v.d; break;
    case INDIMQ_SP_BOOLEAN: m.value = c.v.b; break;
    case INDIMQ_SP_STRING: case INDIMQ_SP_TEXT: case INDIMQ_SP_UUID: case INDIMQ_SP_BYTES: case INDIMQ_SP_FILE:
        m.value = std::string(reinterpret_cast<const char*>(c.v.s.data), c.v.s.len);
        break;
    default: break;
    }
    return m;
}

}  // namespace

std::string Payload::encode() const {
    auto cm = to_c(metrics);
    std::uint64_t s = seq.value_or(0);
    std::size_t cap = 256;
    for (const auto& m : metrics) cap += 64 + m.name.size() + (std::holds_alternative<std::string>(m.value) ? std::get<std::string>(m.value).size() : 0);
    std::string out(cap, '\0');
    int n = indimq_sp_encode(reinterpret_cast<std::uint8_t*>(out.data()), out.size(), timestamp, seq ? &s : nullptr, cm.data(), cm.size());
    check(n, "sparkplug encode");
    out.resize(static_cast<std::size_t>(n));
    return out;
}

Payload Payload::decode(std::string_view b) {
    indimq_sp_payload p{};
    std::vector<indimq_sp_metric> cm(64);
    auto data = reinterpret_cast<const std::uint8_t*>(b.data());
    check(indimq_sp_decode(data, b.size(), &p, cm.data(), cm.size()), "sparkplug decode");
    if (p.metric_count > cm.size()) {
        cm.resize(p.metric_count);
        check(indimq_sp_decode(data, b.size(), &p, cm.data(), cm.size()), "sparkplug decode");
    }
    Payload out;
    out.timestamp = p.timestamp;
    if (p.has_seq) out.seq = p.seq;
    for (std::size_t i = 0; i < p.metric_count; i++) out.metrics.push_back(from_c(cm[i]));
    return out;
}

const Metric* Payload::find(std::string_view name) const {
    for (const auto& m : metrics)
        if (m.name == name) return &m;
    return nullptr;
}

// ---------------------------------------------------------------- edge node

struct EdgeNode::Strings {
    // Everything the C options point to.
    std::string url, client_id, username, password, ca, cert, key, server_name;
};

extern "C" {
static void c_command(indimq_sp_node*, const char* device, const indimq_sp_metric* m, std::size_t n, void* user) {
    auto* o = static_cast<EdgeNodeOptions*>(user);
    if (!o->on_command) return;
    Command cmd;
    if (device) cmd.device = device;
    for (std::size_t i = 0; i < n; i++) cmd.metrics.push_back(from_c(m[i]));
    try {
        o->on_command(cmd);
    } catch (...) {
    }
}
}

EdgeNode::EdgeNode(EdgeNodeOptions options) : o_(std::move(options)), s_(std::make_unique<Strings>()) {
    const Options& c = o_.client;
    s_->url = c.url;
    s_->client_id = c.client_id;
    s_->username = c.username.value_or("");
    s_->password = c.password.value_or("");
    s_->ca = c.tls.ca_file;
    s_->cert = c.tls.cert_file;
    s_->key = c.tls.key_file;
    s_->server_name = c.tls.server_name;
    indimq_sp_node_options so;
    indimq_sp_node_options_init(&so);
    so.group_id = o_.group_id.c_str();
    so.edge_node_id = o_.edge_node_id.c_str();
    so.on_command = c_command;
    so.user = &o_;
    indimq_options& co = so.client;
    co.url = s_->url.c_str();
    co.client_id = s_->client_id.c_str();
    co.username = c.username ? s_->username.c_str() : nullptr;
    co.password = c.password ? s_->password.data() : nullptr;
    co.password_len = c.password ? s_->password.size() : 0;
    co.version = static_cast<std::uint8_t>(c.version);
    co.keep_alive = static_cast<std::uint16_t>(c.keep_alive.count());
    co.tls.ca_file = s_->ca.empty() ? nullptr : s_->ca.c_str();
    co.tls.cert_file = s_->cert.empty() ? nullptr : s_->cert.c_str();
    co.tls.key_file = s_->key.empty() ? nullptr : s_->key.c_str();
    co.tls.server_name = s_->server_name.empty() ? nullptr : s_->server_name.c_str();
    co.tls.key_exchange = static_cast<int>(c.tls.key_exchange);
    co.reconnect = c.reconnect;
    co.reconnect_min_ms = static_cast<std::uint32_t>(c.reconnect_min.count());
    co.reconnect_max_ms = static_cast<std::uint32_t>(c.reconnect_max.count());
    co.connect_timeout_ms = static_cast<std::uint32_t>(c.connect_timeout.count());
    co.max_packet_size = c.max_packet_size;
    co.outbox_size = c.outbox_size;
    check(indimq_sp_node_create(&node_, &so), "sparkplug node");
}

EdgeNode::~EdgeNode() { indimq_sp_node_destroy(node_); }

void EdgeNode::connect() {
    check(indimq_sp_node_connect(node_), "sparkplug connect");
    check(indimq_start(indimq_sp_node_client(node_)), "start");
}

void EdgeNode::birth(const std::vector<Metric>& m) {
    auto c = to_c(m);
    check(indimq_sp_node_birth(node_, c.data(), c.size()), "NBIRTH");
}
void EdgeNode::data(const std::vector<Metric>& m) {
    auto c = to_c(m);
    check(indimq_sp_node_data(node_, c.data(), c.size()), "NDATA");
}
void EdgeNode::rebirth() { check(indimq_sp_node_rebirth(node_), "rebirth"); }
void EdgeNode::device_birth(const std::string& d, const std::vector<Metric>& m) {
    auto c = to_c(m);
    check(indimq_sp_device_birth(node_, d.c_str(), c.data(), c.size()), "DBIRTH");
}
void EdgeNode::device_data(const std::string& d, const std::vector<Metric>& m) {
    auto c = to_c(m);
    check(indimq_sp_device_data(node_, d.c_str(), c.data(), c.size()), "DDATA");
}
void EdgeNode::device_death(const std::string& d) { check(indimq_sp_device_death(node_, d.c_str()), "DDEATH"); }
void EdgeNode::disconnect() { indimq_sp_node_disconnect(node_); }
std::uint64_t EdgeNode::bd_seq() const { return indimq_sp_node_bdseq(node_); }
bool EdgeNode::is_born() const { return indimq_sp_node_is_born(node_); }

}  // namespace indimq::sparkplug
