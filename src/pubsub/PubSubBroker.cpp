#include "PubSubBroker.h"
#include "../serializer/RespSerializer.h"
#include <vector>

using namespace std;

bool PubSubBroker::matches(const string &pattern, const string &channel) const
{
    size_t rows = pattern.size() + 1;
    size_t columns = channel.size() + 1;
    vector<vector<bool>> dp(rows, vector<bool>(columns, false));
    dp[0][0] = true;

    for (size_t i = 1; i < rows; i++)
    {
        if (pattern[i - 1] == '*') dp[i][0] = dp[i - 1][0];
    }

    for (size_t i = 1; i < rows; i++)
    {
        for (size_t j = 1; j < columns; j++)
        {
            if (pattern[i - 1] == '*') dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
            else if (pattern[i - 1] == '?' || pattern[i - 1] == channel[j - 1]) dp[i][j] = dp[i - 1][j - 1];
        }
    }
    return dp.back().back();
}

void PubSubBroker::setSender(function<void(int, const string &)> callback)
{
    lock_guard<mutex> lock(mutex);
    sender = move(callback);
}

size_t PubSubBroker::subscribe(int clientId, const string &channel)
{
    lock_guard<mutex> lock(mutex);
    channels[channel].insert(clientId);
    clientChannels[clientId].insert(channel);
    return clientChannels[clientId].size() + clientPatterns[clientId].size();
}

size_t PubSubBroker::psubscribe(int clientId, const string &pattern)
{
    lock_guard<mutex> lock(mutex);
    patterns[pattern].insert(clientId);
    clientPatterns[clientId].insert(pattern);
    return clientChannels[clientId].size() + clientPatterns[clientId].size();
}

size_t PubSubBroker::unsubscribe(int clientId, const string &channel)
{
    lock_guard<mutex> lock(mutex);
    auto it = channels.find(channel);
    if (it != channels.end())
    {
        it->second.erase(clientId);
        if (it->second.empty()) channels.erase(it);
    }
    clientChannels[clientId].erase(channel);
    return clientChannels[clientId].size() + clientPatterns[clientId].size();
}

size_t PubSubBroker::punsubscribe(int clientId, const string &pattern)
{
    lock_guard<mutex> lock(mutex);
    auto it = patterns.find(pattern);
    if (it != patterns.end())
    {
        it->second.erase(clientId);
        if (it->second.empty()) patterns.erase(it);
    }
    clientPatterns[clientId].erase(pattern);
    return clientChannels[clientId].size() + clientPatterns[clientId].size();
}

void PubSubBroker::unsubscribeAll(int clientId)
{
    lock_guard<mutex> lock(mutex);
    for (const auto &channel : clientChannels[clientId])
    {
        channels[channel].erase(clientId);
        if (channels[channel].empty()) channels.erase(channel);
    }
    for (const auto &pattern : clientPatterns[clientId])
    {
        patterns[pattern].erase(clientId);
        if (patterns[pattern].empty()) patterns.erase(pattern);
    }
    clientChannels.erase(clientId);
    clientPatterns.erase(clientId);
}

long long PubSubBroker::publish(const string &channel, const string &message)
{
    vector<pair<int, string>> deliveries;
    function<void(int, const string &)> callback;
    {
        lock_guard<mutex> lock(mutex);
        callback = sender;
        auto direct = channels.find(channel);
        if (direct != channels.end())
        {
            for (int clientId : direct->second)
            {
                deliveries.push_back({clientId, RespSerializer::array({"message", channel, message})});
            }
        }
        for (const auto &subscription : patterns)
        {
            if (!matches(subscription.first, channel)) continue;
            for (int clientId : subscription.second)
            {
                deliveries.push_back({clientId, RespSerializer::array({"pmessage", subscription.first, channel, message})});
            }
        }
    }

    if (callback)
    {
        for (const auto &delivery : deliveries) callback(delivery.first, delivery.second);
    }
    return static_cast<long long>(deliveries.size());
}
