#pragma once

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

using namespace std;

class ReplicationManager
{
    private:
        string replId;
        uint64_t replicationOffset = 0;
        vector<int> replicaFDs;
        deque<char> backlog;
        size_t backlogLimit = 1024 * 1024;
        bool isReplica = false;
        string masterHost;
        int masterPort = 0;
        int masterFD = -1;
        mutex mutex;
        function<void(const string &)> sender;

        string serializeCommand(const vector<string> &command) const;
        void appendBacklog(const string &data);

    public:
        ReplicationManager();
        void setSender(function<void(const string &)> callback);
        bool configureReplica(const string &host, int port);
        bool isReplicaNode() const;
        void addReplica(int clientFD);
        void removeReplica(int clientFD);
        void propagateCommand(const vector<string> &command);
        uint64_t offset() const;
        string id() const;
        size_t connectedReplicas() const;
        string info() const;
};
