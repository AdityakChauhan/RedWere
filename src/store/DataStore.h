#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include "SortedSet.h"

using namespace std;

struct StreamID
{
    uint64_t milliseconds = 0;
    uint64_t sequence = 0;

    bool operator<(const StreamID &other) const
    {
        if (milliseconds != other.milliseconds)
        {
            return milliseconds < other.milliseconds;
        }
        return sequence < other.sequence;
    }

    bool operator==(const StreamID &other) const
    {
        return milliseconds == other.milliseconds && sequence == other.sequence;
    }
};

struct PendingEntry
{
    StreamID id;
    string consumerName;
    chrono::steady_clock::time_point deliveredAt;
    size_t deliveryCount = 0;
};

struct Consumer
{
    string name;
    map<StreamID, PendingEntry> pending;
};

struct ConsumerGroup
{
    string name;
    StreamID lastDeliveredId;
    unordered_map<string, Consumer> consumers;
    map<StreamID, PendingEntry> pending;
};

struct Stream
{
    map<StreamID, unordered_map<string, string>> entries;
    optional<StreamID> lastId = nullopt;
    unordered_map<string, ConsumerGroup> groups;
};

using Value = variant<string, deque<string>, Stream, SortedSet>;

struct Entry
{
    Value value;
    optional<chrono::steady_clock::time_point> expireAt = nullopt;
};

struct StringCommandResult
{
    bool wrongType = false;
    optional<string> value = nullopt;
};


struct IntegerCommandResult
{
    bool wrongType = false;
    bool invalidInteger = false;
    long long value = 0;
};struct VectorCommandResult
{
    bool wrongType = false;
    bool nullValue = false;
    vector<string> values;
};

struct BlockingPopResult
{
    bool wrongType = false;
    bool timedOut = false;
    string key;
    string value;
};

struct StreamEntry
{
    StreamID id;
    unordered_map<string, string> fields;
};

struct XAddResult
{
    bool wrongType = false;
    bool invalidId = false;
    bool notGreater = false;
    string id;
};

struct StreamRangeResult
{
    bool wrongType = false;
    bool invalidId = false;
    vector<StreamEntry> entries;
};

struct StreamReadStream
{
    string key;
    vector<StreamEntry> entries;
};

struct StreamReadResult
{
    bool wrongType = false;
    bool invalidId = false;
    bool timedOut = false;
    vector<StreamReadStream> streams;
    bool noGroup = false;
};

struct XGroupResult
{
    bool wrongType = false;
    bool invalidId = false;
    bool noStream = false;
    bool groupExists = false;
    bool noGroup = false;
    long long integer = 0;
};

struct PendingSummaryResult
{
    bool wrongType = false;
    bool noGroup = false;
    long long total = 0;
    optional<StreamID> smallest = nullopt;
    optional<StreamID> largest = nullopt;
    vector<pair<string, long long>> consumers;
};

struct PendingDetail
{
    StreamID id;
    string consumerName;
    long long idleMs = 0;
    size_t deliveryCount = 0;
};

struct PendingDetailsResult
{
    bool wrongType = false;
    bool invalidId = false;
    bool noGroup = false;
    vector<PendingDetail> entries;
};

struct ZAddResult
{
    bool wrongType = false;
    long long added = 0;
};

struct ZRankResult
{
    bool wrongType = false;
    optional<size_t> value = nullopt;
};

struct ZScoreResult
{
    bool wrongType = false;
    optional<double> value = nullopt;
};

struct ZRangeResult
{
    bool wrongType = false;
    vector<string> values;
};
class DataStore
{
private:
    unordered_map<string, Entry> store;
    mutable shared_mutex mutex;
    condition_variable_any listCv;
    condition_variable_any streamCv;
    thread cleanupThread;
    atomic<bool> stopCleanup = false;

    void cleanupExpiredKeys();
    unordered_map<string, Entry>::iterator findValidIterator(const string &key);
    BlockingPopResult blockingPop(const vector<string> &keys, chrono::milliseconds timeout, bool fromLeft);
    StreamReadResult readStreams(const vector<pair<string, string>> &requests, bool resolveDollarIds, optional<size_t> count);

public:
    DataStore();
    ~DataStore();

    void set(const string &key, const string &value, optional<chrono::steady_clock::time_point> expireAt = nullopt);
    StringCommandResult get(const string &key);
    IntegerCommandResult incr(const string &key);
    bool del(const string &key);
    bool exists(const string &key);
    bool expire(const string &key, chrono::seconds ttl);
    bool pexpire(const string &key, chrono::milliseconds ttl);
    long long ttl(const string &key);
    long long pttl(const string &key);
    bool persist(const string &key);

    optional<size_t> rpush(const string &key, const vector<string> &values);
    optional<size_t> lpush(const string &key, const vector<string> &values);
    optional<size_t> llen(const string &key);
    optional<vector<string>> lrange(const string &key, int l, int r);
    StringCommandResult lpop(const string &key);
    VectorCommandResult lpop(const string &key, size_t count);
    StringCommandResult rpop(const string &key);
    VectorCommandResult rpop(const string &key, size_t count);
    StringCommandResult lindex(const string &key, int index);
    optional<long long> linsert(const string &key, const string &position, const string &pivot, const string &value);
    optional<long long> lrem(const string &key, long long count, const string &value);
    BlockingPopResult blpop(const vector<string> &keys, chrono::milliseconds timeout);
    BlockingPopResult brpop(const vector<string> &keys, chrono::milliseconds timeout);

    XAddResult xadd(const string &key, const string &idSpec, const vector<pair<string, string>> &fields);
    optional<size_t> xlen(const string &key);
    StreamRangeResult xrange(const string &key, const string &start, const string &end, optional<size_t> count, bool reverse);
    StreamReadResult xread(const vector<pair<string, string>> &requests, optional<chrono::milliseconds> blockTimeout, optional<size_t> count = nullopt);

    XGroupResult xgroupCreate(const string &key, const string &groupName, const string &idSpec, bool mkstream);
    StreamReadResult xreadgroup(const string &groupName, const string &consumerName, const vector<pair<string, string>> &requests);
    XGroupResult xack(const string &key, const string &groupName, const vector<string> &ids);
    PendingSummaryResult xpendingSummary(const string &key, const string &groupName);
    PendingDetailsResult xpendingDetails(const string &key, const string &groupName, const string &start, const string &end, size_t count, optional<string> consumerName);
    XGroupResult xgroupDestroy(const string &key, const string &groupName);
    XGroupResult xgroupDelConsumer(const string &key, const string &groupName, const string &consumerName);
    XGroupResult xgroupSetId(const string &key, const string &groupName, const string &idSpec);
    ZAddResult zadd(const string &key, const vector<pair<double, string>> &members);
    ZScoreResult zscore(const string &key, const string &member);
    optional<size_t> zcard(const string &key, bool &wrongType);
    ZRankResult zrank(const string &key, const string &member, bool reverse);
    ZRangeResult zrange(const string &key, long long start, long long stop, bool reverse);
    optional<size_t> zcount(const string &key, double minimum, double maximum, bool &wrongType);
    optional<size_t> zrem(const string &key, const vector<string> &members, bool &wrongType);
    ZScoreResult zincrby(const string &key, double amount, const string &member);
    vector<pair<string, Entry>> snapshot() const;
};
