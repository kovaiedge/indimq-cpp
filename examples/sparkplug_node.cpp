// A Sparkplug B edge node with one device.
//   ./example_cpp_sparkplug_node mqtt://localhost:1883
#include <iostream>
#include <thread>

#include "indimq/sparkplug.hpp"

using namespace indimq::sparkplug;

int main(int argc, char** argv) {
    EdgeNodeOptions o;
    o.client.url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    o.group_id = "plant1";
    o.edge_node_id = "example-cpp-gateway";
    o.on_command = [](const Command& c) {
        std::cout << "command for " << c.device.value_or("(node)") << ": " << c.metrics.size() << " metrics\n";
    };
    EdgeNode node(o);
    node.connect();
    node.birth({metric("Temperature", 21.5), metric("Firmware", "1.4.2")});
    node.device_birth("pump-1", {metric("Speed", 1450), metric("Running", true)});
    double t = 21.5;
    for (int i = 0; i < 30; i++) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        try {
            node.data({metric("Temperature", t += 0.2)});
        } catch (const indimq::Error& e) {
            std::cerr << "not sent: " << e.what() << "\n";  // offline: the node births again later
        }
    }
    node.disconnect();
}
