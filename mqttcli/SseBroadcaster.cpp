#include "SseBroadcaster.h"

#ifndef DOXYGEN_SHOULD_SKIP_THIS
#include <mutex>
#include <vector>
#endif

static std::mutex sseClientsMutex;
static std::vector<std::shared_ptr<express::Response>> sseClients;

static std::mutex replayCallbackMutex;
static std::function<void(const std::shared_ptr<express::Response> &)> replayCallback;

void addSseClient(const std::shared_ptr<express::Response> &res) {
    std::lock_guard<std::mutex> lock(sseClientsMutex);
    sseClients.push_back(res);
}

void sendSseToClient(const std::shared_ptr<express::Response> &res, const nlohmann::json &data) {
    if (res->isConnected()) {
        res->sendFragment("data:" + data.dump());
        res->sendFragment();
    }
}

void broadcastSse(const nlohmann::json &measurement) {
    std::lock_guard<std::mutex> lock(sseClientsMutex);

    for (const auto &client : sseClients) {
        sendSseToClient(client, measurement);
    }
}

void setSavedMeasurementsReplayCallback(
    std::function<void(const std::shared_ptr<express::Response> &)> callback) {
    std::lock_guard<std::mutex> lock(replayCallbackMutex);
    replayCallback = std::move(callback);
}

bool replaySavedMeasurementsToClient(const std::shared_ptr<express::Response> &res) {
    std::function<void(const std::shared_ptr<express::Response> &)> callbackCopy;

    {
        std::lock_guard<std::mutex> lock(replayCallbackMutex);
        callbackCopy = replayCallback;
    }

    if (callbackCopy) {
        callbackCopy(res);
        return true;
    } else {
        nlohmann::json warning;
        warning["ok"] = false;
        warning["type"] = "no_replay_callback";
        warning["error"] = "No MQTT/DB client is ready yet";

        sendSseToClient(res, warning);
        return false;
    }
}
