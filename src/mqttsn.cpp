#include "indimq/mqttsn.hpp"

#include <atomic>
#include <mutex>
#include <thread>

#include "indimq/mqttsn.h"

namespace indimq::mqttsn {

struct Client::Impl {
    Options o;
    std::vector<const char*> pre_names;
    std::vector<std::uint16_t> pre_ids;
    indimq_sn* sn = nullptr;
    std::recursive_mutex m;  // serialises calls with the poll thread
    std::vector<std::pair<std::string, std::function<void(const Message&)>>> handlers;
    std::atomic<bool> stop{false};
    std::thread poller;
};

extern "C" {
static void c_msg(indimq_sn*, const char* topic, const std::uint8_t* payload, std::size_t len, int qos, bool retain, void* user) {
    auto* p = static_cast<Client::Impl*>(user);
    Message m{topic, std::string(reinterpret_cast<const char*>(payload), len), qos, retain};
    for (auto& [filter, h] : p->handlers) {
        if (!indimq_topic_matches(indimq_str(filter.c_str()), indimq_str(topic))) continue;
        try {
            h(m);
        } catch (...) {
        }
    }
}
}

Client::Client(Options o) : p_(std::make_unique<Impl>()) {
    p_->o = std::move(o);
    const Options& opt = p_->o;
    for (const auto& [name, id] : opt.predefined) {
        p_->pre_names.push_back(name.c_str());
        p_->pre_ids.push_back(id);
    }
    indimq_sn_options so;
    indimq_sn_options_init(&so);
    so.host = opt.host.c_str();
    so.port = opt.port;
    so.client_id = opt.client_id.c_str();
    so.keep_alive = static_cast<std::uint16_t>(opt.keep_alive.count());
    so.clean = opt.clean;
    so.retry_ms = static_cast<std::uint32_t>(opt.retry.count());
    so.retries = static_cast<std::uint8_t>(opt.retries);
    so.predefined_topics = p_->pre_names.data();
    so.predefined_ids = p_->pre_ids.data();
    so.predefined_count = p_->pre_ids.size();
    if (opt.will) {
        so.will_topic = opt.will->topic.c_str();
        so.will_msg = opt.will->payload.data();
        so.will_len = opt.will->payload.size();
        so.will_qos = static_cast<std::uint8_t>(opt.will->qos);
        so.will_retain = opt.will->retain;
    }
    so.reconnect = opt.reconnect;
    so.on_message = c_msg;
    so.user = p_.get();
    check(indimq_sn_create(&p_->sn, &so), "mqtt-sn create");
}

Client::~Client() {
    p_->stop = true;
    if (p_->poller.joinable()) p_->poller.join();
    indimq_sn_destroy(p_->sn);
}

void Client::connect() {
    {
        std::lock_guard<std::recursive_mutex> g(p_->m);
        check(indimq_sn_connect(p_->sn), "mqtt-sn connect");
    }
    if (!p_->poller.joinable()) {
        p_->poller = std::thread([p = p_.get()] {
            while (!p->stop) {
                {
                    std::lock_guard<std::recursive_mutex> g(p->m);
                    if (indimq_sn_poll(p->sn, 20) == INDIMQ_ERR_CLOSED) return;
                }
                std::this_thread::yield();
            }
        });
    }
}

void Client::publish(std::string_view topic, std::string_view payload, int qos, bool retain) {
    std::string t(topic);
    std::lock_guard<std::recursive_mutex> g(p_->m);
    check(indimq_sn_publish(p_->sn, t.c_str(), payload.data(), payload.size(), qos, retain), "mqtt-sn publish");
}

void Client::subscribe(std::string_view filter, int qos, std::function<void(const Message&)> handler) {
    std::string f(filter);
    std::lock_guard<std::recursive_mutex> g(p_->m);
    check(indimq_sn_subscribe(p_->sn, f.c_str(), qos), "mqtt-sn subscribe");
    p_->handlers.emplace_back(f, std::move(handler));
}

void Client::unsubscribe(std::string_view filter) {
    std::string f(filter);
    std::lock_guard<std::recursive_mutex> g(p_->m);
    auto& h = p_->handlers;
    for (auto it = h.begin(); it != h.end();) it = it->first == f ? h.erase(it) : it + 1;
    check(indimq_sn_unsubscribe(p_->sn, f.c_str()), "mqtt-sn unsubscribe");
}

void Client::sleep(std::chrono::seconds d) {
    std::lock_guard<std::recursive_mutex> g(p_->m);
    check(indimq_sn_sleep(p_->sn, static_cast<std::uint16_t>(d.count())), "mqtt-sn sleep");
}

void Client::wake() {
    std::lock_guard<std::recursive_mutex> g(p_->m);
    check(indimq_sn_wake(p_->sn), "mqtt-sn wake");
}

void Client::disconnect() {
    std::lock_guard<std::recursive_mutex> g(p_->m);
    indimq_sn_disconnect(p_->sn);
}

bool Client::is_active() const {
    std::lock_guard<std::recursive_mutex> g(p_->m);
    return indimq_sn_state(p_->sn) == INDIMQ_SN_ACTIVE;
}

void Client::publish_qos_neg1(const std::string& host, std::uint16_t port, std::uint16_t topic_id, std::string_view payload) {
    check(indimq_sn_publish_qos_neg1(nullptr, host.c_str(), port, topic_id, nullptr, payload.data(), payload.size(), false), "mqtt-sn qos -1");
}

void Client::publish_qos_neg1(const std::string& host, std::uint16_t port, const std::string& short_topic, std::string_view payload) {
    check(indimq_sn_publish_qos_neg1(nullptr, host.c_str(), port, 0, short_topic.c_str(), payload.data(), payload.size(), false),
          "mqtt-sn qos -1");
}

}  // namespace indimq::mqttsn
