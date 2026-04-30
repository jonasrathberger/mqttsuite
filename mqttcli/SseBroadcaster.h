#ifndef MQTTSUITE_MQTTCLI_SSEBROADCASTER_H
#define MQTTSUITE_MQTTCLI_SSEBROADCASTER_H

#include <express/legacy/in/WebApp.h>
#include <nlohmann/json.hpp>

#ifndef DOXYGEN_SHOULD_SKIP_THIS
#include <functional>
#include <memory>
#endif

void addSseClient(const std::shared_ptr<express::Response> &res);

void sendSseToClient(const std::shared_ptr<express::Response> &res,
                     const nlohmann::json &measurement);

void broadcastSse(const nlohmann::json &measurement);

void setSavedMeasurementsReplayCallback(
    std::function<void(const std::shared_ptr<express::Response> &)> callback);

bool replaySavedMeasurementsToClient(const std::shared_ptr<express::Response> &res);

#endif
