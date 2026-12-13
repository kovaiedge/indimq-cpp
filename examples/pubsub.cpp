// Publish and subscribe with reconnect, a will and a bounded queue.
//   ./example_cpp_pubsub mqtt://localhost:1883
#include <iostream>
#include <thread>

#include "indimq/client.hpp"

int main(int argc, char** argv) {
    indimq::Options o;
    o.url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    o.client_id = "example-cpp-sensor";
    o.will = indimq::Will{"example/status", "offline", indimq::QoS::AtLeastOnce, true};
    indimq::Client client(o);
    client.on_event([](const indimq::Event& e) { std::cerr << "event " << e.type << "\n"; });
    try {
        client.connect();
    } catch (const indimq::Error& e) {
        std::cerr << e.what() << "\n";
        return 1;
    }
    client.publish("example/status", "online", {indimq::QoS::AtLeastOnce, true}).get();
    auto sub = client.subscribe("example/temperature", indimq::QoS::AtLeastOnce, indimq::Limit::drop_oldest(1000));

    std::thread producer([&] {
        double t = 20.0;
        for (int i = 0; i < 30; i++) {
            t += 0.1;
            try {
                client.publish("example/temperature", std::to_string(t), {indimq::QoS::AtLeastOnce}).get();  // waits in the outbox while offline
            } catch (const indimq::Error& e) {
                std::cerr << "publish: " << e.what() << "\n";
            }
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    });
    while (auto m = sub.recv(std::chrono::seconds(5))) std::cout << m->topic << " = " << m->payload << "\n";
    producer.join();
}
