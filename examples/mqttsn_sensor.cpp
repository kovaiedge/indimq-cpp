// An MQTT-SN sensor talking to a gateway over UDP.
//   ./example_cpp_mqttsn_sensor 127.0.0.1 1884
#include <iostream>
#include <thread>

#include "indimq/mqttsn.hpp"

int main(int argc, char** argv) {
    indimq::mqttsn::Options o;
    o.host = argc > 1 ? argv[1] : "127.0.0.1";
    o.port = static_cast<std::uint16_t>(argc > 2 ? std::stoi(argv[2]) : 1884);
    o.client_id = "example-cpp-sn";
    o.will = indimq::Will{"example/sn/status", "offline", indimq::QoS::AtLeastOnce, false};
    indimq::mqttsn::Client sn(o);
    sn.connect();
    sn.subscribe("example/sn/cmd/#", 1, [](const indimq::mqttsn::Message& m) { std::cout << m.topic << " -> " << m.payload << "\n"; });
    for (int v = 1; v <= 30; v++) {
        sn.publish("example/sn/counter", std::to_string(v), 1);
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
    sn.disconnect();
}
