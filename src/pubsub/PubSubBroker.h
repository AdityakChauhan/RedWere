#pragma once

#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>

using namespace std;

class PubSubBroker
{
    private:
        unordered_map<string, unordered_set<int>> channels;
        unordered_map<string, unordered_set<int>> patterns;
        unordered_map<int, unordered_set<string>> clientChannels;
        unordered_map<int, unordered_set<string>> clientPatterns;
        function<void(int, const string &)> sender;
        mutex mutex;

        bool matches(const string &pattern, const string &channel) const;

    public:
        void setSender(function<void(int, const string &)> callback);
        size_t subscribe(int clientId, const string &channel);
        size_t psubscribe(int clientId, const string &pattern);
        size_t unsubscribe(int clientId, const string &channel);
        size_t punsubscribe(int clientId, const string &pattern);
        void unsubscribeAll(int clientId);
        long long publish(const string &channel, const string &message);
};
