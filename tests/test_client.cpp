// Integration tests against a real IndiMQ broker (set INDIMQ_BIN).
#include <atomic>
#include <iostream>
#include <thread>

#include "broker.hpp"
#include "indimq/indimq.hpp"

using namespace indimq;
using namespace std::chrono_literals;

static broker_t B;

#define CHECK(cond)                                                                     \
    do {                                                                                \
        if (!(cond)) {                                                                  \
            std::cerr << __FILE__ << ":" << __LINE__ << ": CHECK failed: " #cond "\n";  \
            std::exit(1);                                                               \
        }                                                                               \
    } while (0)

template <class F>
static void run(const char* name, F f) {
    std::cerr << "test " << name << " ... ";
    try {
        f();
    } catch (const std::exception& e) {
        std::cerr << "exception: " << e.what() << "\n";
        std::exit(1);
    }
    std::cerr << "ok\n";
}

static Options opts(const std::string& id, int version = 5) {
    Options o;
    o.url = B.tcp;
    o.client_id = id;
    o.version = version;
    o.reconnect_min = 50ms;
    o.reconnect_max = 200ms;
    return o;
}

static void pubsub() {
    for (int v : {4, 5}) {
        Client sub(opts("sub" + std::to_string(v), v)), pub(opts("pub" + std::to_string(v), v));
        sub.connect();
        pub.connect();
        auto s = sub.subscribe("t/+", QoS::ExactlyOnce);
        for (int q = 0; q <= 2; q++) {
            PublishOptions po;
            po.qos = static_cast<QoS>(q);
            po.content_type = "text/plain";
            po.user_properties = {{"k", "v"}};
            pub.publish("t/" + std::to_string(q), "m" + std::to_string(q), po).get();
            auto m = s.recv(5s);
            CHECK(m && m->topic == "t/" + std::to_string(q) && m->payload == "m" + std::to_string(q) && static_cast<int>(m->qos) == q);
            if (v == 5) CHECK(m->content_type == "text/plain" && m->user_property("k") == "v");
            else CHECK(!m->content_type);
        }
        // binary payload with NULs
        std::string bin("a\0b", 3);
        pub.publish("t/bin", bin, {QoS::AtLeastOnce}).get();
        CHECK(s.recv(5s)->payload == bin);
        // handler subscription and RAII unsubscribe
        std::atomic<int> seen{0};
        {
            auto h = sub.subscribe("h/#", QoS::AtLeastOnce, [&](const Message& m) { seen += m.payload == "x"; });
            pub.publish("h/1", "x", {QoS::AtLeastOnce}).get();
            for (int i = 0; i < 200 && !seen; i++) std::this_thread::sleep_for(10ms);
            CHECK(seen == 1);
        }
        pub.publish("h/1", "x", {QoS::AtLeastOnce}).get();
        std::this_thread::sleep_for(200ms);
        CHECK(seen == 1);
        // a refused publish surfaces as an exception from the future
        bool threw = false;
        try {
            pub.publish("a/+", "x").get();
        } catch (const Error& e) {
            threw = e.code() == INDIMQ_ERR_INVALID_TOPIC;
        }
        CHECK(threw);
    }
}

static void limits_and_backpressure() {
    Options o = opts("lim");
    o.keep_alive = 2s;
    Client c(o), pub(opts("lim-pub"));
    c.connect();
    pub.connect();
    auto oldest = c.subscribe("lim/#", QoS::AtLeastOnce, Limit::drop_oldest(10));
    auto newest = c.subscribe("lim/#", QoS::AtLeastOnce, Limit::drop_newest(10));
    auto all = c.subscribe("lim/#", QoS::AtLeastOnce);
    for (int i = 0; i < 50; i++) pub.publish_async("lim/x", std::to_string(i), {QoS::AtLeastOnce});
    pub.publish("lim/x", "end", {QoS::AtLeastOnce}).get();
    while (all.recv(5s)->payload != "end") {
    }
    CHECK(oldest.size() == 10 && oldest.dropped() == 41 && oldest.recv()->payload == "41");
    CHECK(newest.size() == 10 && newest.dropped() == 41 && newest.recv()->payload == "0");
    oldest.close();
    newest.close();
    all.close();

    auto slow = c.subscribe("slow/#", QoS::AtLeastOnce, Limit::block(5));
    for (int i = 0; i < 200; i++) pub.publish_async("slow/x", std::to_string(i), {QoS::AtLeastOnce});
    std::this_thread::sleep_for(5s);
    CHECK(c.is_connected());               // a paused client keeps its connection
    CHECK(slow.size() < 200);              // reading stopped
    c.publish("other", "outgoing still works").get();
    for (int i = 0; i < 200; i++) {
        auto m = slow.recv(5s);
        CHECK(m && m->payload == std::to_string(i));
    }
    CHECK(slow.dropped() == 0);
}

static void request_response() {
    Client svc(opts("svc")), caller(opts("caller"));
    svc.connect();
    caller.connect();
    Client* s = &svc;
    auto calls = svc.subscribe("svc/echo", QoS::AtLeastOnce, [s](const Message& req) { s->respond(req, "echo:" + req.payload, QoS::AtLeastOnce); });
    CHECK(caller.request("svc/echo", "one").payload == "echo:one");
    CHECK(caller.request("svc/echo", "two", 5s).payload == "echo:two");
    bool timed_out = false;
    try {
        caller.request("svc/none", "?", 300ms);
    } catch (const Error& e) {
        timed_out = e.code() == INDIMQ_ERR_TIMEOUT;
    }
    CHECK(timed_out);
}

static void reconnect_and_events() {
    Client c(opts("roamer"));
    std::atomic<int> connected{0}, disconnected{0};
    c.on_event([&](const Event& e) {
        if (e.type == Event::Connected) connected++;
        if (e.type == Event::Disconnected) disconnected++;
    });
    c.connect();
    auto s = c.subscribe("cmd/roamer", QoS::AtLeastOnce);
    broker_stop(&B);
    for (int i = 0; i < 200 && c.is_connected(); i++) std::this_thread::sleep_for(20ms);
    CHECK(!c.is_connected() && disconnected >= 1);
    auto pending = c.publish("telemetry/roamer", "while offline", {QoS::AtLeastOnce});
    broker_spawn(&B);
    CHECK(pending.wait_for(10s) == std::future_status::ready);
    pending.get();
    CHECK(connected >= 1);
    Client w(opts("watcher"));
    w.connect();
    w.publish("cmd/roamer", "hello again", {QoS::AtLeastOnce}).get();
    auto m = s.recv(5s);
    CHECK(m && m->payload == "hello again");
}

static void tls() {
    if (!B.has_tls) return;
    Options o;
    o.url = B.tls;
    o.tls.ca_file = B.ca;
    Client c(o);
    c.connect();
    c.publish("via/tls", "x", {QoS::AtLeastOnce}).get();
    Options bad;
    bad.url = B.tls;
    Client u(bad);
    bool threw = false;
    try {
        u.connect();
    } catch (const Error& e) {
        threw = e.code() == INDIMQ_ERR_TLS;
    }
    CHECK(threw);
}

static void sparkplug_node() {
    using namespace indimq::sparkplug;
    Client host(opts("host"));
    host.connect();
    auto hs = host.subscribe("spBv1.0/plant1/#", QoS::AtLeastOnce);
    auto next = [&] {
        for (;;) {
            auto m = hs.recv(10s);
            CHECK(m);
            if (m->topic.find("CMD/") == std::string::npos) return std::make_pair(m->topic, Payload::decode(m->payload));
        }
    };
    std::atomic<int> cmds{0};
    std::string cmd_device;
    std::int64_t cmd_value = 0;
    EdgeNodeOptions o;
    o.client = opts("");
    o.group_id = "plant1";
    o.edge_node_id = "gw7";
    o.on_command = [&](const Command& c) {
        cmd_device = c.device.value_or("");
        cmd_value = c.metrics.at(0).as<std::int64_t>().value_or(-1);
        cmds++;
    };
    EdgeNode node(o);
    node.connect();
    bool threw = false;
    try {
        node.data({metric("x", 1)});
    } catch (const Error& e) {
        threw = e.code() == INDIMQ_ERR_NOT_CONNECTED;
    }
    CHECK(threw);
    node.birth({metric("Temperature", 21.5), metric("Running", true)});
    node.device_birth("pump", {metric("Speed", 1450)});
    node.data({metric("Temperature", 22.0)});
    node.device_data("pump", {metric("Speed", -3)});
    auto [t1, p1] = next();
    CHECK(t1 == "spBv1.0/plant1/NBIRTH/gw7" && p1.seq == 0u && p1.find("bdSeq")->as<std::int64_t>() == 0);
    CHECK(p1.find("Node Control/Rebirth")->as<bool>() == false && p1.find("Temperature")->as<double>() == 21.5);
    const char* expect[] = {"spBv1.0/plant1/DBIRTH/gw7/pump", "spBv1.0/plant1/NDATA/gw7", "spBv1.0/plant1/DDATA/gw7/pump"};
    for (int i = 0; i < 3; i++) {
        auto [t, p] = next();
        CHECK(t == expect[i] && p.seq == static_cast<std::uint64_t>(i + 1));
        if (i == 2) CHECK(p.metrics.at(0).as<std::int64_t>() == -3);
    }
    Payload rebirth;
    rebirth.metrics = {metric("Node Control/Rebirth", true)};
    host.publish("spBv1.0/plant1/NCMD/gw7", rebirth.encode(), {QoS::AtLeastOnce}).get();
    CHECK(next().first == "spBv1.0/plant1/NBIRTH/gw7");
    CHECK(next().first == "spBv1.0/plant1/DBIRTH/gw7/pump");
    Payload set;
    set.metrics = {metric("Speed", 900)};
    host.publish("spBv1.0/plant1/DCMD/gw7/pump", set.encode(), {QoS::AtLeastOnce}).get();
    for (int i = 0; i < 200 && !cmds; i++) std::this_thread::sleep_for(10ms);
    CHECK(cmds == 1 && cmd_device == "pump" && cmd_value == 900);
    node.device_death("pump");
    CHECK(next().first == "spBv1.0/plant1/DDEATH/gw7/pump");
    node.disconnect();
    auto [td, pd] = next();
    CHECK(td == "spBv1.0/plant1/NDEATH/gw7" && pd.find("bdSeq")->as<std::int64_t>() == 0 && !pd.seq);
}

static void mqttsn_client() {
    Client w(opts("sn-watch"));
    w.connect();
    auto ws = w.subscribe("plant/#", QoS::ExactlyOnce);
    mqttsn::Options o;
    o.port = B.sn_port;
    o.client_id = "sensor-9";
    o.retry = 500ms;
    o.predefined = {{"plant/line1/temperature", 100}};
    mqttsn::Client sn(o);
    sn.connect();
    sn.publish("plant/line1/pressure", "1.2", 1);
    sn.publish("plant/line1/temperature", "21.5", 2);
    auto a = ws.recv(5s), b = ws.recv(5s);
    CHECK(a && a->topic == "plant/line1/pressure" && a->payload == "1.2");
    CHECK(b && b->topic == "plant/line1/temperature" && b->payload == "21.5");
    std::atomic<int> got{0};
    std::string last;
    std::mutex lm;
    sn.subscribe("cmd/#", 1, [&](const mqttsn::Message& m) {
        std::lock_guard<std::mutex> g(lm);
        last = m.payload;
        got++;
    });
    w.publish("cmd/sensor-9/rate", "5s", {QoS::AtLeastOnce}).get();
    for (int i = 0; i < 300 && !got; i++) std::this_thread::sleep_for(10ms);
    CHECK(got == 1 && last == "5s");
    mqttsn::Client::publish_qos_neg1("127.0.0.1", B.sn_port, 100, "-1");
    auto c = ws.recv(5s);
    CHECK(c && c->payload == "-1");
    sn.disconnect();
    CHECK(!sn.is_active());
}

int main() {
    if (!broker_start(&B, "classic")) {
        std::cerr << "set INDIMQ_BIN to an indimqd binary to run the tests\n";
        return 77;
    }
    run("pubsub", pubsub);
    run("limits_and_backpressure", limits_and_backpressure);
    run("request_response", request_response);
    run("reconnect_and_events", reconnect_and_events);
    run("tls", tls);
    run("sparkplug_node", sparkplug_node);
    run("mqttsn_client", mqttsn_client);
    broker_stop(&B);
    return 0;
}
