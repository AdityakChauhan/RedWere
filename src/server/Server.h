#pragma once

#include "../store/DataStore.h"
#include "../dispatch/CommandDispatcher.h"
#include "../persistence/RdbManager.h"
#include "../persistence/AofManager.h"
#include "../pubsub/PubSubBroker.h"
#include "../auth/AuthManager.h"
#include <mutex>

struct ServerConfig
{
    string rdbPath = "dump.rdb";
    int rdbInterval = 300;
    string aofPath = "aof.log";
    string aofFsync = "everysec";
    string requirePassword;
    int port = 6379;
};

class Server {
    private:
        DataStore store;
        CommandDispatcher dispatcher;
        PubSubBroker pubSubBroker;
        AuthManager authManager;
        mutex sendMutex;
        RdbManager rdbManager;
        AofManager aofManager;
        int lSocketFD;
        int listeningPort;
        static constexpr int DEFAULT_BACKLOG = 128;
        bool createSocket();
        bool configureSocket();
        bool bindSocket();
        bool startListening();
        void acceptConnections();
        void communicate(int clientFD);
        bool sendResponse(int clientFD, const string &response);
    public:
        explicit Server(const ServerConfig &config = ServerConfig());
        void start();
};
