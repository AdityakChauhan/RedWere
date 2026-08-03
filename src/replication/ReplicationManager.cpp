#include "ReplicationManager.h"
#include <algorithm>
#include <chrono>
#include <random>
#include <sstream>

using namespace std;

ReplicationManager::ReplicationManager()
{
    mt19937_64 random(static_cast<uint64_t>(chrono::system_clock::now().time_since_epoch().count()));
    stringstream stream;
    stream << hex << random() << random();
    replId = stream.str();
}

void ReplicationManager::setSender(function<void(const string &)> callback)
{
    lock_guard<mutex> lock(mutex);
    sender = move(callback);
}

bool ReplicationManager::configureReplica(const string &host, int port)
{
    if (host.empty() || port <= 0 || port > 65535) return false;
    lock_guard<mutex> lock(mutex);
    isReplica = true;
    masterHost = host;
    masterPort = port;
    return true;
}

bool ReplicationManager::isReplicaNode() const { return isReplica; }

void ReplicationManager::addReplica(int clientFD)
{
    lock_guard<mutex> lock(mutex);
    replicaFDs.push_back(clientFD);
}

void ReplicationManager::removeReplica(int clientFD)
{
    lock_guard<mutex> lock(mutex);
    replicaFDs.erase(remove(replicaFDs.begin(), replicaFDs.end(), clientFD), replicaFDs.end());
}

string ReplicationManager::serializeCommand(const vector<string> &command) const
{
    string data = "*" + to_string(command.size()) + "\r\n";
    for (const auto &argument : command) data += "$" + to_string(argument.size()) + "\r\n" + argument + "\r\n";
    return data;
}

void ReplicationManager::appendBacklog(const string &data)
{
    for (char value : data) backlog.push_back(value);
    while (backlog.size() > backlogLimit) backlog.pop_front();
}

void ReplicationManager::propagateCommand(const vector<string> &command)
{
    lock_guard<mutex> lock(mutex);
    if (isReplica || command.empty()) return;
    string data = serializeCommand(command);
    replicationOffset += data.size();
    appendBacklog(data);
    if (sender) sender(data);
}

uint64_t ReplicationManager::offset() const { return replicationOffset; }
string ReplicationManager::id() const { return replId; }
size_t ReplicationManager::connectedReplicas() const { return replicaFDs.size(); }

string ReplicationManager::info() const
{
    return string("role:") + (isReplica ? "slave" : "master") + "\r\n" +
           "master_replid:" + replId + "\r\n" +
           "master_repl_offset:" + to_string(replicationOffset) + "\r\n" +
           "connected_slaves:" + to_string(replicaFDs.size()) + "\r\n";
}
