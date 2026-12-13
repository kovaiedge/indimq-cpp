# Changelog

All notable changes are recorded here. Format: [Keep a Changelog](https://keepachangelog.com/), versions follow SemVer.

## [Unreleased]

First release, on indimq-c 0.1.0.

- Community files: SUPPORT.md, CODE_OF_CONDUCT.md, SECURITY.md, issue forms and a Sponsor button.
- `indimq::Client`: MQTT 3.1.1 and 5 over `mqtt://`, `mqtts://` (with post-quantum key exchange on OpenSSL 3.5+)
  and `unix://`. Reconnect, resubscribe, resend, offline outbox, MQTT 5 properties.
- `publish()` returns `std::future<void>`; errors are `indimq::Error` exceptions.
- RAII subscriptions: queue mode with limits (drop oldest, drop newest, backpressure) or handler mode.
- MQTT 5 request/response.
- `indimq::sparkplug::EdgeNode` and `Payload` encode/decode.
- `indimq::mqttsn::Client` for MQTT-SN gateways over UDP.
