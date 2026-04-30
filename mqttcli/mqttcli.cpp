/*
 * MQTTSuite - A lightweight MQTT Integration System
 * Copyright (C) Volker Christian <me@vchrist.at>
 *               2022, 2023, 2024, 2025, 2026
 *
 * This program is free software: you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the Free
 * Software Foundation, either version 3 of the License, or (at your option)
 * any later version.
 *
 * This program is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU General Public License for
 * more details.
 *
 * You should have received a copy of the GNU General Public License along
 * with this program. If not, see <https://www.gnu.org/licenses/>.
 */

/*
 * MIT License
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

#include "SocketContextFactory.h"
#include "SseBroadcaster.h"
#include "config.h"
#include "lib/ConfigSections.h"
#include <database/mariadb/MariaDBClient.h>
#include <mysql.h>

#ifdef LINK_SUBPROTOCOL_STATIC

#include "websocket/SubProtocolFactory.h"

#include <web/websocket/client/SubProtocolFactorySelector.h>

#endif

#if defined(LINK_WEBSOCKET_STATIC) || defined(LINK_SUBPROTOCOL_STATIC)

#include <web/websocket/client/SocketContextUpgradeFactory.h>

#endif

#include <core/SNodeC.h>
#include <express/legacy/in/WebApp.h>
#include <express/middleware/StaticMiddleware.h>
#include <net/config/ConfigInstance.h>
#include <nlohmann/json.hpp>
//
#include <net/in/stream/legacy/SocketClient.h>
#include <net/in/stream/tls/SocketClient.h>
#include <net/in6/stream/legacy/SocketClient.h>
#include <net/in6/stream/tls/SocketClient.h>
#include <net/un/stream/legacy/SocketClient.h>
#include <net/un/stream/tls/SocketClient.h>
#include <web/http/client/ConfigHTTP.h>
#include <web/http/http_utils.h>
#include <web/http/legacy/in/Client.h>
#include <web/http/legacy/in6/Client.h>
#include <web/http/legacy/un/Client.h>
#include <web/http/tls/in/Client.h>
#include <web/http/tls/in6/Client.h>
#include <web/http/tls/un/Client.h>

#ifndef DOXYGEN_SHOULD_SKIP_THIS

#include <log/Logger.h>
//
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <list>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#endif

static void reportState(const std::string &instanceName,
                        const core::socket::SocketAddress &socketAddress,
                        const core::socket::State &state) {
    switch (state) {
    case core::socket::State::OK:
        VLOG(1) << instanceName << ": connected to '" << socketAddress.toString() << "'";
        break;
    case core::socket::State::DISABLED:
        VLOG(1) << instanceName << ": disabled";
        break;
    case core::socket::State::ERROR:
        VLOG(1) << instanceName << ": " << socketAddress.toString() << ": " << state.what();
        break;
    case core::socket::State::FATAL:
        VLOG(1) << instanceName << ": " << socketAddress.toString() << ": " << state.what();
        break;
    }
}

static void logResponse(const std::shared_ptr<web::http::client::Request> &req,
                        const std::shared_ptr<web::http::client::Response> &res) {
    VLOG(1) << req->getConnectionName() << " HTTP response for: " << req->method << " " << req->url
            << " HTTP/" << req->httpMajor << "." << req->httpMinor << "\n"
            << httputils::toString(
                   req->method, req->url,
                   "HTTP/" + std::to_string(req->httpMajor) + "." + std::to_string(req->httpMinor),
                   req->getQueries(), req->getHeaders(), req->getTrailer(), req->getCookies(), {})
            << "\n"
            << httputils::toString(res->httpVersion, res->statusCode, res->reason, res->headers,
                                   res->cookies, res->body);
}

template <template <typename SocketContextFactoryT, typename... ArgsT> typename SocketClient>
static SocketClient<mqtt::mqttcli::SocketContextFactory> startClient(
    const std::string &instanceName,
    const std::function<void(typename SocketClient<mqtt::mqttcli::SocketContextFactory>::Config *)>
        &configurator) {
    using Client = SocketClient<mqtt::mqttcli::SocketContextFactory>;
    using SocketAddress = typename Client::SocketAddress;

    Client socketClient = core::socket::stream::Client<Client>(instanceName, configurator);

    socketClient.getConfig()->setRetry();
    socketClient.getConfig()->setRetryBase(1);
    socketClient.getConfig()->setReconnect();
    socketClient.getConfig()->setDisabled();

    socketClient.connect(
        [instanceName](const SocketAddress &socketAddress, const core::socket::State &state) {
            reportState(instanceName, socketAddress, state);
        });

    return socketClient;
}

template <typename HttpClient>
static HttpClient
startClient(const std::string &name,
            const std::function<void(typename HttpClient::Config *)> &configurator) {
    using SocketAddress = typename HttpClient::SocketAddress;

    const HttpClient httpClient(
        name,
        [](const std::shared_ptr<web::http::client::MasterRequest> &req) {
            const std::string connectionName =
                req->getSocketContext()->getSocketConnection()->getConnectionName();
            const std::string target = req->getSocketContext()
                                           ->getSocketConnection()
                                           ->getConfigInstance()
                                           ->getSubCommand<web::http::client::ConfigHTTP>()
                                           ->getOption("--target")
                                           ->as<std::string>();

            req->set("Sec-WebSocket-Protocol", "mqtt");

            req->upgrade(
                target, "websocket",
                [connectionName](bool success) {
                    VLOG(1) << connectionName << ": HTTP Upgrade (http -> websocket||"
                            << "mqtt" << ") start " << (success ? "success" : "failed");
                },
                [connectionName](const std::shared_ptr<web::http::client::Request> &req,
                                 const std::shared_ptr<web::http::client::Response> &res,
                                 bool success) {
                    logResponse(req, res);

                    VLOG(1) << connectionName << ": HTTP Upgrade "
                            << (success ? "success" : "failed");
                },
                [connectionName](const std::shared_ptr<web::http::client::Request> &req,
                                 const std::string &message) {
                    VLOG(1) << connectionName << ": Response parse error: " << message;
                    VLOG(1) << "  Request was: " << req->method << " " << req->url << " HTTP/"
                            << req->httpMajor << "." << req->httpMinor << "\n"
                            << httputils::toString(req->method, req->url,
                                                   "HTTP/" + std::to_string(req->httpMajor) + "." +
                                                       std::to_string(req->httpMinor),
                                                   req->getQueries(), req->getHeaders(),
                                                   req->getTrailer(), req->getCookies(), {})
                            << "\n";
                });
        },
        []([[maybe_unused]] const std::shared_ptr<web::http::client::Request> &req) {
            VLOG(1) << "Session ended";
        });

    configurator(httpClient.getConfig());

    httpClient.getConfig()->setRetry();
    httpClient.getConfig()->setRetryBase(1);
    httpClient.getConfig()->setReconnect();
    httpClient.getConfig()->setDisabled();

    httpClient.connect(
        [name](const SocketAddress &socketAddress, const core::socket::State &state) {
            reportState(name, socketAddress, state);
        });

    return httpClient;
}

static void createConfig(net::config::ConfigInstance *config) {
    config->newSubCommand<mqtt::mqttcli::lib::ConfigSession>();
    config->newSubCommand<mqtt::mqttcli::lib::ConfigSubscribe>();
    config->newSubCommand<mqtt::mqttcli::lib::ConfigPublish>();
    config->newSubCommand<mqtt::mqttcli::lib::ConfigDatabase>();

    config->setRequireCallback([config]() {
        if (!config->getDisabled() && config->getShowConfigTriggerApp() == nullptr &&
            config->getParent()->getOption("--write-config")->count() == 0) {
            const mqtt::mqttcli::lib::ConfigPublish *pubApp =
                config->getSubCommand<mqtt::mqttcli::lib::ConfigPublish>();
            const mqtt::mqttcli::lib::ConfigSubscribe *subApp =
                config->getSubCommand<mqtt::mqttcli::lib::ConfigSubscribe>();

            if (pubApp->getTopic().empty() && subApp->getTopic().empty()) {
                throw CLI::RequiresError(config->getParent()->getName() + ":" +
                                             config->getInstanceName() +
                                             " requires at least one of {sub | pub}",
                                         CLI::ExitCodes::RequiresError);
            }

            if (!pubApp->getTopic().empty()) {
                VLOG(0) << "[" << Color::Code::FG_LIGHT_GREEN << "Success"
                        << Color::Code::FG_DEFAULT << "] " << "Bootstrap of "
                        << config->getInstanceName() << ":pub";
            }

            if (!subApp->getTopic().empty()) {
                VLOG(0) << "[" << Color::Code::FG_LIGHT_GREEN << "Success"
                        << Color::Code::FG_DEFAULT << "] " << "Bootstrap of "
                        << config->getInstanceName() << ":sub";
            }
        }
    });
}

static void createWSConfig(net::config::ConfigInstance *config) {
    createConfig(config);

    config->getSubCommand<web::http::client::ConfigHTTP>()
        ->addOption("--target", "Websocket endpoint", "string", "/ws",
                    CLI::TypeValidator<std::string>())
        ->configurable();
}

using WebApp = express::legacy::in::WebApp;

static std::unique_ptr<database::mariadb::MariaDBClient> webMariaDB;
static std::unique_ptr<WebApp> dashboardWebApp;

static std::string getEnvOr(const char *name, const std::string &fallback) {
    const char *value = std::getenv(name);

    if (value == nullptr || *value == '\0') {
        return fallback;
    }

    return value;
}

static bool getEnvBool(const char *name, bool fallback) {
    const std::string value = getEnvOr(name, fallback ? "true" : "false");

    return value == "1" || value == "true" || value == "TRUE" || value == "yes" ||
           value == "YES" || value == "on" || value == "ON";
}

static uint16_t getEnvPort(const char *name, uint16_t fallback) {
    const std::string value = getEnvOr(name, "");

    if (value.empty()) {
        return fallback;
    }

    try {
        const unsigned long port = std::stoul(value);

        if (port > 65535) {
            throw std::out_of_range("port must be between 0 and 65535");
        }

        return static_cast<uint16_t>(port);
    } catch (const std::exception &e) {
        VLOG(0) << name << "='" << value << "' is invalid: " << e.what()
                << ". Falling back to " << fallback;

        return fallback;
    }
}

static void reportListenState(const std::string &instanceName,
                              const core::socket::SocketAddress &socketAddress,
                              const core::socket::State &state) {
    switch (state) {
    case core::socket::State::OK:
        VLOG(0) << instanceName << ": listening on '" << socketAddress.toString() << "'";
        break;
    case core::socket::State::DISABLED:
        VLOG(0) << instanceName << ": disabled";
        break;
    case core::socket::State::ERROR:
        VLOG(0) << instanceName << ": " << socketAddress.toString() << ": " << state.what();
        break;
    case core::socket::State::FATAL:
        VLOG(0) << instanceName << ": " << socketAddress.toString() << ": " << state.what();
        break;
    }
}

int main(int argc, char *argv[]) {
    core::SNodeC::init(argc, argv);

    if (!getEnvBool("MQTTCLI_DASHBOARD_DISABLED", false)) {
        const uint16_t dashboardPort = getEnvPort("MQTTCLI_DASHBOARD_PORT", 8090);
        const std::string frontendRoot =
            getEnvOr("MQTTCLI_FRONTEND_ROOT", "/home/max/src/PervasiveComputing/frontend");

        webMariaDB = std::make_unique<database::mariadb::MariaDBClient>(
            database::mariadb::MariaDBConnectionDetails{
                .connectionName = "web-db",
                .hostname = getEnvOr("MQTTCLI_WEB_DB_HOST", "127.0.0.1"),
                .username = getEnvOr("MQTTCLI_WEB_DB_USER", "root"),
                .password = getEnvOr("MQTTCLI_WEB_DB_PASSWORD", "m00st3rm4nn"),
                .database = getEnvOr("MQTTCLI_WEB_DB_NAME", "max"),
                .port = getEnvPort("MQTTCLI_WEB_DB_PORT", 3306),
                .socket = getEnvOr("MQTTCLI_WEB_DB_SOCKET", ""),
                .flags = 0,
            },
            [](const database::mariadb::MariaDBState &state) {
                if (state.connected) {
                    VLOG(0) << "web-db MariaDB: Connected";
                } else if (state.error != 0) {
                    VLOG(0) << "web-db MariaDB: " << state.errorMessage << " [" << state.error
                            << "]";
                } else {
                    VLOG(0) << "web-db MariaDB: Lost connection";
                }
            });

        dashboardWebApp = std::make_unique<WebApp>();

        dashboardWebApp->get("/api/measurements/stream", [] APPLICATION(req, res) {
            if (web::http::ciContains(req->get("Accept"), "text/event-stream")) {
                res->set({{"Content-Type", "text/event-stream"},
                          {"Cache-Control", "no-cache"},
                          {"Connection", "keep-alive"},
                          {"Access-Control-Allow-Origin", "*"}});

                res->sendHeader();

                addSseClient(res);

                nlohmann::json connected;
                connected["ok"] = true;
                connected["type"] = "connected";
                sendSseToClient(res, connected);
                replaySavedMeasurementsToClient(res);

                if (webMariaDB) {
                    webMariaDB->query(
                        "SELECT device_id, ts, lat, lon, temp_c, tds_ppm, turb_ntu, ph_level "
                        "FROM measurements "
                        "ORDER BY ts ASC",
                        [res](const MYSQL_ROW row) {
                            if (row != nullptr) {
                                nlohmann::json measurement;

                                measurement["device_id"] = row[0] ? row[0] : "";
                                measurement["ts"] = row[1] ? row[1] : "";

                                if (row[2]) {
                                    measurement["lat"] = std::atof(row[2]);
                                } else {
                                    measurement["lat"] = nullptr;
                                }

                                if (row[3]) {
                                    measurement["lon"] = std::atof(row[3]);
                                } else {
                                    measurement["lon"] = nullptr;
                                }

                                if (row[4]) {
                                    measurement["temp_c"] = std::atof(row[4]);
                                } else {
                                    measurement["temp_c"] = nullptr;
                                }

                                if (row[5]) {
                                    measurement["tds_ppm"] = std::atof(row[5]);
                                } else {
                                    measurement["tds_ppm"] = nullptr;
                                }

                                if (row[6]) {
                                    measurement["turb_ntu"] = std::atof(row[6]);
                                } else {
                                    measurement["turb_ntu"] = nullptr;
                                }

                                if (row[7]) {
                                    measurement["ph_level"] = std::atof(row[7]);
                                } else {
                                    measurement["ph_level"] = nullptr;
                                }

                                sendSseToClient(res, measurement);
                            }
                        },
                        [res](const std::string &errorString, unsigned int errorNumber) {
                            nlohmann::json error;
                            error["ok"] = false;
                            error["type"] = "db_error";
                            error["error"] = errorString;
                            error["code"] = errorNumber;

                            sendSseToClient(res, error);
                        });
                }
            } else {
                res->status(400).send("Expected Accept: text/event-stream\n");
            }
        });

        VLOG(0) << "mqttcli dashboard: serving frontend from '" << frontendRoot << "'";
        dashboardWebApp->use(express::middleware::StaticMiddleware(frontendRoot));

        dashboardWebApp->listen(
            dashboardPort, [](const WebApp::SocketAddress &socketAddress,
                              const core::socket::State &state) {
                reportListenState("mqttcli dashboard", socketAddress, state);
            });
    } else {
        VLOG(0) << "mqttcli dashboard: disabled by MQTTCLI_DASHBOARD_DISABLED";
    }

#if defined(CONFIG_MQTTSUITE_CLI_TCP_IPV4)
    startClient<net::in::stream::legacy::SocketClient>( //
        "in-mqtt", [](net::in::stream::legacy::config::ConfigSocketClient *config) {
            config->Remote::setPort(1883);
            config->setDisableNagleAlgorithm();

            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TLS_IPV4)
    startClient<net::in::stream::tls::SocketClient>( //
        "in-mqtts", [](net::in::stream::tls::config::ConfigSocketClient *config) {
            config->Remote::setPort(1883);
            config->setDisableNagleAlgorithm();

            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TCP_IPV6)
    startClient<net::in6::stream::legacy::SocketClient>( //
        "in6-mqtt", [](net::in6::stream::legacy::config::ConfigSocketClient *config) {
            config->Remote::setPort(1883);
            config->setDisableNagleAlgorithm();

            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TLS_IPV6)
    startClient<net::in6::stream::tls::SocketClient>( //
        "in6-mqtts", [](net::in6::stream::tls::config::ConfigSocketClient *config) {
            config->Remote::setPort(1883);
            config->setDisableNagleAlgorithm();

            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_UNIX)
    startClient<net::un::stream::legacy::SocketClient>( //
        "un-mqtt", [](net::un::stream::legacy::config::ConfigSocketClient *config) {
            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_UNIX_TLS)
    startClient<net::un::stream::tls::SocketClient>( //
        "un-mqtts", [](net::un::stream::tls::config::ConfigSocketClient *config) {
            createConfig(config); // cppcheck-suppress throwInEntryPoint
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TCP_IPV4) && defined(CONFIG_MQTTSUITE_CLI_WS)
    startClient<web::http::legacy::in::Client>( //
        "in-wsmqtt", [](net::in::stream::legacy::config::ConfigSocketClient *config) {
            config->Remote::setPort(8080);
            config->setDisableNagleAlgorithm();

            createWSConfig(config);
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TLS_IPV4) && defined(CONFIG_MQTTSUITE_CLI_WSS)
    startClient<web::http::tls::in::Client>( //
        "in-wsmqtts", [](net::in::stream::tls::config::ConfigSocketClient *config) {
            config->Remote::setPort(8088);
            config->setDisableNagleAlgorithm();

            createWSConfig(config);
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TCP_IPV6) && defined(CONFIG_MQTTSUITE_CLI_WS)
    startClient<web::http::legacy::in6::Client>( //
        "in6-wsmqtt", [](net::in6::stream::legacy::config::ConfigSocketClient *config) {
            config->Remote::setPort(8080);
            config->setDisableNagleAlgorithm();

            createWSConfig(config);
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_TLS_IPV6) && defined(CONFIG_MQTTSUITE_CLI_WSS)
    startClient<web::http::tls::in6::Client>( //
        "in6-wsmqtts", [](net::in6::stream::tls::config::ConfigSocketClient *config) {
            config->Remote::setPort(8088);
            config->setDisableNagleAlgorithm();

            createWSConfig(config);
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_UNIX) && defined(CONFIG_MQTTSUITE_CLI_WS)
    startClient<web::http::legacy::un::Client>( //
        "un-wsmqtt", [](net::un::stream::legacy::config::ConfigSocketClient *config) {
            createWSConfig(config);
        });
#endif

#if defined(CONFIG_MQTTSUITE_CLI_UNIX_TLS) && defined(CONFIG_MQTTSUITE_CLI_WSS)
    startClient<web::http::tls::un::Client>( //
        "un-wsmqtts",
        [](net::un::stream::tls::config::ConfigSocketClient *config) { createWSConfig(config); });
#endif

    return core::SNodeC::start();
}
