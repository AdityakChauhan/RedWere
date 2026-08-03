#pragma once

#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "../store/DataStore.h"
class PubSubBroker;
class AuthManager;
using namespace std;

struct ClientContext
{
    bool inTransaction = false;
    bool txError = false;
    bool dirtyWatch = false;
    vector<vector<string>> txQueue;
    unordered_set<string> watchedKeys;
    bool subscribeMode = false;
    unordered_set<string> channels;
    unordered_set<string> patterns;
    bool authenticated = false;
    string currentUser = "default";
};

class CommandDispatcher
{
private:
    DataStore &store;
    unordered_map<string, function<string(const vector<string> &)>> handlers;
    unordered_map<string, unordered_set<int>> watchMap;
    unordered_map<int, ClientContext *> clients;
    PubSubBroker *pubSubBroker = nullptr;
    AuthManager *authManager = nullptr;
    function<void(const vector<string> &)> writeObserver;
    function<string()> bgsaveHandler;
    function<string()> lastsaveHandler;
    function<string()> bgrewriteaofHandler;

    string executeCommand(const vector<string> &command);
    bool validateCommand(const vector<string> &command) const;
    bool isWriteCommand(const string &commandName) const;
    string firstWriteKey(const vector<string> &command, const string &commandName) const;
    void markKeyDirty(const string &key);
    void clearWatches(int clientId, ClientContext &ctx);

public:
    string dispatch(const vector<string> &command);
    string dispatch(const vector<string> &command, ClientContext &ctx, int clientId);
    void disconnectClient(int clientId, ClientContext &ctx);
    void setWriteObserver(function<void(const vector<string> &)> observer);
    void setPubSubBroker(PubSubBroker *broker);
    void setAuthManager(AuthManager *manager);
    void setPersistenceHandlers(function<string()> bgsave, function<string()> lastsave, function<string()> bgrewriteaof);

    explicit CommandDispatcher(DataStore &store);
};
