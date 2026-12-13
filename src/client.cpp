#include "indimq/client.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <mutex>
#include <unordered_map>

#include "indimq/indimq.h"

namespace indimq {

void check(int rc, const char* what) {
    if (rc < 0) throw Error(rc, std::string(what) + ": " + indimq_strerror(rc));
}

std::optional<std::string> Message::user_property(std::string_view name) const {
    for (const auto& [k, v] : user_properties)
        if (k == name) return v;
    return std::nullopt;
}

namespace {

std::string str(indimq_bytes b) { return b.data ? std::string(reinterpret_cast<const char*>(b.data), b.len) : std::string(); }

indimq_bytes bytes(std::string_view s) { return {reinterpret_cast<const std::uint8_t*>(s.data()), s.size()}; }

Message to_message(const indimq_message* m) {
    Message out;
    out.topic = str(m->topic);
    out.payload = str(m->payload);
    out.qos = static_cast<QoS>(m->qos);
    out.retain = m->retain;
    if (const indimq_props* p = m->props) {
        if (INDIMQ_PROP_HAS(p, INDIMQ_P_CONTENT_TYPE)) out.content_type = str(p->content_type);
        if (INDIMQ_PROP_HAS(p, INDIMQ_P_RESPONSE_TOPIC)) out.response_topic = str(p->response_topic);
        if (INDIMQ_PROP_HAS(p, INDIMQ_P_CORRELATION_DATA)) out.correlation_data = str(p->correlation_data);
        std::size_t it = 0;
        indimq_bytes k, v;
        while (indimq_props_user_next(p, &it, &k, &v)) out.user_properties.emplace_back(str(k), str(v));
    }
    return out;
}

// Owns everything a C indimq_props points to.
struct Props {
    indimq_props p{};
    std::vector<indimq_user_prop> up;

    explicit Props(const PublishOptions& o) {
        if (o.message_expiry) {
            p.message_expiry = static_cast<std::uint32_t>(o.message_expiry->count());
            INDIMQ_PROP_SET(&p, INDIMQ_P_MESSAGE_EXPIRY);
        }
        if (o.content_type) {
            p.content_type = bytes(*o.content_type);
            INDIMQ_PROP_SET(&p, INDIMQ_P_CONTENT_TYPE);
        }
        if (o.response_topic) {
            p.response_topic = bytes(*o.response_topic);
            INDIMQ_PROP_SET(&p, INDIMQ_P_RESPONSE_TOPIC);
        }
        if (o.correlation_data) {
            p.correlation_data = bytes(*o.correlation_data);
            INDIMQ_PROP_SET(&p, INDIMQ_P_CORRELATION_DATA);
        }
        for (const auto& [k, v] : o.user_properties) up.push_back({bytes(k), bytes(v)});
        p.user_props = up.data();
        p.user_prop_count = up.size();
    }
    const indimq_props* get() const { return (p.present || p.user_prop_count) ? &p : nullptr; }
};

}  // namespace

namespace detail {

struct Route {
    Core* core = nullptr;
    std::string filter;
    MessageHandler handler;  // set: callback mode
    Limit limit;
    std::mutex m;
    std::condition_variable cv;
    std::deque<Message> q;
    std::uint64_t dropped = 0;
    bool closed = false;
    bool blocking = false;  // counted in Core::blocked
};

struct Core {
    Options o;
    indimq_client* c = nullptr;
    indimq_will will{};
    std::mutex m;
    std::unordered_map<std::uint32_t, std::promise<void>> pending;
    std::deque<std::pair<std::uint32_t, int>> early;  // completions that beat their promise
    std::vector<std::shared_ptr<Route>> routes;
    std::unordered_map<std::string, int> filter_refs;
    EventHandler on_event;
    std::atomic<int> blocked{0};

    void update_pause() {
        // Every writer re-checks after writing, so the last one leaves the right value.
        for (;;) {
            bool want = blocked.load() > 0;
            indimq_set_paused(c, want);
            if (want == (blocked.load() > 0)) return;
        }
    }

    void complete(std::uint32_t token, int rc) {
        std::lock_guard<std::mutex> g(m);
        auto it = pending.find(token);
        if (it == pending.end()) {
            early.emplace_back(token, rc);
            if (early.size() > 4096) early.pop_front();
            return;
        }
        settle(it->second, rc);
        pending.erase(it);
    }

    void settle(std::promise<void>& p, int rc) {
        if (rc == INDIMQ_OK) p.set_value();
        else p.set_exception(std::make_exception_ptr(Error(rc, std::string("publish: ") + indimq_strerror(rc), indimq_last_reason(c))));
    }

    std::future<void> track(std::uint32_t token) {
        std::promise<void> p;
        auto f = p.get_future();
        std::lock_guard<std::mutex> g(m);
        auto e = std::find_if(early.begin(), early.end(), [&](auto& x) { return x.first == token; });
        if (e != early.end()) {
            settle(p, e->second);
            early.erase(e);
        } else {
            pending.emplace(token, std::move(p));
        }
        return f;
    }

    void close_route(Route& r) {
        bool unblock = false;
        {
            std::lock_guard<std::mutex> g(r.m);
            if (r.closed) return;
            r.closed = true;
            unblock = r.blocking;
            r.blocking = false;
        }
        r.cv.notify_all();
        if (unblock) {
            --blocked;
            update_pause();
        }
    }
};

}  // namespace detail

using detail::Core;
using detail::Route;

extern "C" {
static void c_on_message(indimq_client*, const indimq_message* m, void* user) {
    auto* r = static_cast<Route*>(user);
    if (r->handler) {
        {
            std::lock_guard<std::mutex> g(r->m);
            if (r->closed) return;
        }
        Message msg = to_message(m);
        try {
            r->handler(msg);
        } catch (...) {  // never let exceptions cross into C
        }
        return;
    }
    bool now_blocking = false;
    {
        std::lock_guard<std::mutex> g(r->m);
        if (r->closed) return;
        auto cap = r->limit.capacity;
        if (cap && r->q.size() >= *cap) {
            if (r->limit.overflow == Overflow::DropOldest) {
                r->q.pop_front();
                ++r->dropped;
            } else if (r->limit.overflow == Overflow::DropNewest) {
                ++r->dropped;
                return;
            }
        }
        r->q.push_back(to_message(m));
        if (r->limit.overflow == Overflow::Block && cap && r->q.size() >= *cap && !r->blocking) {
            r->blocking = true;
            now_blocking = true;
        }
    }
    r->cv.notify_one();
    if (now_blocking) {
        ++r->core->blocked;
        r->core->update_pause();
    }
}

static void c_on_global(indimq_client*, const indimq_message*, void*) {}  // messages no Subscription wants

static void c_on_complete(indimq_client*, std::uint32_t token, int rc, void* user) { static_cast<Core*>(user)->complete(token, rc); }

static void c_on_event(indimq_client*, const indimq_event* e, void* user) {
    auto* core = static_cast<Core*>(user);
    EventHandler h;
    {
        std::lock_guard<std::mutex> g(core->m);
        h = core->on_event;
    }
    if (!h) return;
    Event ev{static_cast<Event::Type>(e->type), e->session_present, e->error, e->reason, e->attempt, Millis(e->delay_ms)};
    try {
        h(ev);
    } catch (...) {
    }
}
}

// ---------------------------------------------------------------- Subscription

Subscription& Subscription::operator=(Subscription&& o) noexcept {
    if (this != &o) {
        close();
        core_ = std::move(o.core_);
        route_ = std::move(o.route_);
    }
    return *this;
}

Subscription::~Subscription() { close(); }

std::optional<Message> Subscription::recv(Millis timeout) {
    if (!route_) return std::nullopt;
    Route& r = *route_;
    std::optional<Message> out;
    bool unblock = false;
    {
        std::unique_lock<std::mutex> g(r.m);
        auto ready = [&] { return !r.q.empty() || r.closed; };
        if (timeout == Millis::max()) r.cv.wait(g, ready);
        else r.cv.wait_for(g, timeout, ready);
        if (r.q.empty()) return std::nullopt;
        out = std::move(r.q.front());
        r.q.pop_front();
        if (r.blocking && r.q.size() < *r.limit.capacity) {
            r.blocking = false;
            unblock = true;
        }
    }
    if (unblock) {
        --core_->blocked;
        core_->update_pause();
    }
    return out;
}

std::optional<Message> Subscription::try_recv() { return recv(Millis(0)); }

std::size_t Subscription::size() const {
    if (!route_) return 0;
    std::lock_guard<std::mutex> g(route_->m);
    return route_->q.size();
}

std::uint64_t Subscription::dropped() const {
    if (!route_) return 0;
    std::lock_guard<std::mutex> g(route_->m);
    return route_->dropped;
}

const std::string& Subscription::filter() const {
    static const std::string empty;
    return route_ ? route_->filter : empty;
}

void Subscription::close() {
    if (!route_ || !core_) return;
    Core& core = *core_;
    core.close_route(*route_);
    bool last = false;
    {
        std::lock_guard<std::mutex> g(core.m);
        last = --core.filter_refs[route_->filter] == 0;
        if (last) core.filter_refs.erase(route_->filter);
    }
    // Routes stay allocated until the client goes away: the C core may still hold their pointer.
    if (last && core.c) indimq_unsubscribe(core.c, route_->filter.c_str(), nullptr);
    route_.reset();
    core_.reset();
}

// ---------------------------------------------------------------- Client

Client::Client(Options options) : core_(std::make_shared<Core>()) {
    Core& k = *core_;
    k.o = std::move(options);
    const Options& o = k.o;
    indimq_options co;
    indimq_options_init(&co);
    co.url = o.url.c_str();
    co.client_id = o.client_id.c_str();
    co.username = o.username ? o.username->c_str() : nullptr;
    co.password = o.password ? o.password->data() : nullptr;
    co.password_len = o.password ? o.password->size() : 0;
    co.version = static_cast<std::uint8_t>(o.version);
    co.keep_alive = static_cast<std::uint16_t>(o.keep_alive.count());
    co.clean_start = o.clean_start;
    co.session_expiry = static_cast<std::uint32_t>(o.session_expiry.count());
    if (o.will) {
        k.will = {o.will->topic.c_str(), o.will->payload.data(), o.will->payload.size(), static_cast<std::uint8_t>(o.will->qos), o.will->retain,
                  nullptr};
        co.will = &k.will;
    }
    co.tls.ca_file = o.tls.ca_file.empty() ? nullptr : o.tls.ca_file.c_str();
    co.tls.cert_file = o.tls.cert_file.empty() ? nullptr : o.tls.cert_file.c_str();
    co.tls.key_file = o.tls.key_file.empty() ? nullptr : o.tls.key_file.c_str();
    co.tls.server_name = o.tls.server_name.empty() ? nullptr : o.tls.server_name.c_str();
    co.tls.key_exchange = static_cast<int>(o.tls.key_exchange);
    co.reconnect = o.reconnect;
    co.reconnect_min_ms = static_cast<std::uint32_t>(o.reconnect_min.count());
    co.reconnect_max_ms = static_cast<std::uint32_t>(o.reconnect_max.count());
    co.connect_timeout_ms = static_cast<std::uint32_t>(o.connect_timeout.count());
    co.max_packet_size = o.max_packet_size;
    co.outbox_size = o.outbox_size;
    co.queue_when_offline = o.queue_when_offline;
    co.max_inflight = o.max_inflight;
    co.receive_maximum = o.receive_maximum;
    co.max_subscriptions = o.max_subscriptions;
    co.on_message = c_on_global;
    co.on_event = c_on_event;
    co.on_complete = c_on_complete;
    co.user = &k;
    check(indimq_client_create(&k.c, &co), "create");
}

Client::~Client() {
    if (!core_) return;
    if (core_->c) {
        for (auto& r : core_->routes) core_->close_route(*r);
        indimq_client_destroy(core_->c);  // disconnects, joins the thread
        core_->c = nullptr;
    }
    std::lock_guard<std::mutex> g(core_->m);
    for (auto& [t, p] : core_->pending) p.set_exception(std::make_exception_ptr(Error(INDIMQ_ERR_CLOSED, "client closed")));
    core_->pending.clear();
}

Client::Client(Client&&) noexcept = default;
Client& Client::operator=(Client&&) noexcept = default;

void Client::connect() {
    check(indimq_connect(core_->c), "connect");
    check(indimq_start(core_->c), "start");
}

void Client::start() { check(indimq_start(core_->c), "start"); }

void Client::disconnect() {
    for (auto& r : core_->routes) core_->close_route(*r);
    indimq_disconnect(core_->c);
}

bool Client::is_connected() const { return indimq_is_connected(core_->c); }
std::string Client::client_id() const { return indimq_client_id(core_->c); }
indimq_client* Client::native() const { return core_->c; }

void Client::on_event(EventHandler handler) {
    std::lock_guard<std::mutex> g(core_->m);
    core_->on_event = std::move(handler);
}

static void check_topic(std::string_view t) {
    if (t.find('\0') != std::string_view::npos) throw Error(INDIMQ_ERR_INVALID_TOPIC, "invalid topic");
}

std::future<void> Client::publish(std::string_view topic, std::string_view payload, const PublishOptions& o) {
    check_topic(topic);
    Props props(o);
    std::uint32_t token = 0;
    std::string t(topic);
    check(indimq_publish(core_->c, t.c_str(), payload.data(), payload.size(), static_cast<std::uint8_t>(o.qos), o.retain, props.get(), &token),
          "publish");
    return core_->track(token);
}

void Client::publish_async(std::string_view topic, std::string_view payload, const PublishOptions& o) {
    check_topic(topic);
    Props props(o);
    std::string t(topic);
    check(indimq_publish(core_->c, t.c_str(), payload.data(), payload.size(), static_cast<std::uint8_t>(o.qos), o.retain, props.get(), nullptr),
          "publish");
}

Subscription Client::subscribe_impl(std::string_view filter, std::uint8_t options, MessageHandler handler, std::optional<Limit> limit) {
    check_topic(filter);
    auto r = std::make_shared<Route>();
    r->core = core_.get();
    r->filter = std::string(filter);
    r->handler = std::move(handler);
    r->limit = limit ? *limit : core_->o.subscription_limit;
    {
        std::lock_guard<std::mutex> g(core_->m);
        core_->routes.push_back(r);
        core_->filter_refs[r->filter]++;
    }
    Subscription sub(core_, r);
    std::uint32_t token = 0;
    check(indimq_subscribe(core_->c, r->filter.c_str(), options, c_on_message, r.get(), &token), "subscribe");
    int rc = indimq_wait(core_->c, token, static_cast<std::uint32_t>(core_->o.connect_timeout.count()));
    if (rc == INDIMQ_ERR_REJECTED) throw Error(rc, "subscribe refused", indimq_last_reason(core_->c));
    if (rc < 0 && rc != INDIMQ_ERR_TIMEOUT && rc != INDIMQ_ERR_INVALID) check(rc, "subscribe");
    return sub;  // on timeout (offline) the subscription is sent after reconnecting
}

Subscription Client::subscribe(std::string_view filter, QoS qos, std::optional<Limit> limit) {
    return subscribe_impl(filter, static_cast<std::uint8_t>(qos), nullptr, limit);
}

Subscription Client::subscribe(std::string_view filter, QoS qos, MessageHandler handler) {
    return subscribe_impl(filter, static_cast<std::uint8_t>(qos), std::move(handler), std::nullopt);
}

Subscription Client::subscribe(std::string_view filter, QoS qos, bool no_local, bool rap, int retain_handling, std::optional<Limit> limit) {
    auto opts = static_cast<std::uint8_t>(static_cast<int>(qos) | (no_local ? INDIMQ_NO_LOCAL : 0) | (rap ? INDIMQ_RETAIN_AS_PUBLISHED : 0) |
                                          ((retain_handling & 3) << 4));
    return subscribe_impl(filter, opts, nullptr, limit);
}

Message Client::request(std::string_view topic, std::string_view payload, Millis timeout) {
    check_topic(topic);
    std::string t(topic);
    indimq_reply r{};
    int rc = indimq_request(core_->c, t.c_str(), payload.data(), payload.size(), static_cast<std::uint32_t>(timeout.count()), &r);
    check(rc, "request");
    Message m;
    m.topic = r.topic ? r.topic : "";
    m.payload.assign(reinterpret_cast<const char*>(r.payload), r.len);
    indimq_reply_free(&r);
    return m;
}

void Client::respond(const Message& req, std::string_view payload, QoS qos) {
    if (!req.response_topic) throw Error(INDIMQ_ERR_UNSUPPORTED, "the request has no response topic");
    PublishOptions o;
    o.qos = qos;
    o.correlation_data = req.correlation_data;
    publish_async(*req.response_topic, payload, o);
}

}  // namespace indimq
