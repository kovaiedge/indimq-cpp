// MQTT 5 request/response: a clock service and a caller.
//   ./example_cpp_request mqtt://localhost:1883
#include <ctime>
#include <iostream>
#include <thread>

#include "indimq/client.hpp"

int main(int argc, char** argv) {
    indimq::Options o;
    o.url = argc > 1 ? argv[1] : "mqtt://localhost:1883";
    o.client_id = "example-cpp-clock";
    indimq::Client service(o);
    o.client_id = "example-cpp-caller";
    indimq::Client caller(o);
    service.connect();
    caller.connect();
    auto calls = service.subscribe("example/clock/now", indimq::QoS::AtLeastOnce,
                                   [&](const indimq::Message& req) { service.respond(req, std::to_string(std::time(nullptr))); });
    for (int i = 0; i < 3; i++) {
        std::cout << "server time: " << caller.request("example/clock/now", "").payload << "\n";
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
}
