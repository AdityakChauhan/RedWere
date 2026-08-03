#include "CommandDispatcher.h"
#include "../serializer/RespSerializer.h"
#include "../pubsub/PubSubBroker.h"
#include "../auth/AuthManager.h"
#include <algorithm> //for transform()
#include <cctype>    //for tolower()
#include <cmath>
#include <chrono>
#include <limits>
#include <optional>
#include <unordered_set>
using namespace std;

namespace
{
const string WRONG_TYPE = "WRONGTYPE Operation against a key holding the wrong kind of value";

optional<long long> parseLongLong(const string &value)
{
    try
    {
        size_t pos = 0;
        long long parsed = stoll(value, &pos);
        if (pos != value.size())
        {
            return nullopt;
        }
        return parsed;
    }
    catch (...)
    {
        return nullopt;
    }
}

optional<int> parseInt(const string &value)
{
    auto parsed = parseLongLong(value);
    if (!parsed || *parsed < numeric_limits<int>::min() || *parsed > numeric_limits<int>::max())
    {
        return nullopt;
    }
    return static_cast<int>(*parsed);
}

optional<size_t> parseCount(const string &value)
{
    auto parsed = parseLongLong(value);
    if (!parsed || *parsed < 0)
    {
        return nullopt;
    }
    return static_cast<size_t>(*parsed);
}

optional<chrono::milliseconds> parseTimeout(const string &value)
{
    try
    {
        size_t pos = 0;
        double seconds = stod(value, &pos);
        if (pos != value.size() || seconds < 0)
        {
            return nullopt;
        }
        return chrono::milliseconds(static_cast<long long>(seconds * 1000));
    }
    catch (...)
    {
        return nullopt;
    }
}

optional<double> parseScore(const string &value)
{
    try
    {
        size_t pos = 0;
        double parsed = stod(value, &pos);
        if (pos != value.size() || !isfinite(parsed)) return nullopt;
        return parsed;
    }
    catch (...)
    {
        return nullopt;
    }
}
vector<string> tailValues(const vector<string> &command, size_t start)
{
    return vector<string>(command.begin() + start, command.end());
}
string encodeStreamEntry(const StreamEntry &entry)
{
    vector<string> fieldItems;
    for (const auto &field : entry.fields)
    {
        fieldItems.push_back(RespSerializer::bulkString(field.first));
        fieldItems.push_back(RespSerializer::bulkString(field.second));
    }

    return RespSerializer::rawArray({
        RespSerializer::bulkString(to_string(entry.id.milliseconds) + "-" + to_string(entry.id.sequence)),
        RespSerializer::rawArray(fieldItems)});
}

string encodeStreamEntries(const vector<StreamEntry> &entries)
{
    vector<string> encodedEntries;
    for (const auto &entry : entries)
    {
        encodedEntries.push_back(encodeStreamEntry(entry));
    }
    return RespSerializer::rawArray(encodedEntries);
}

string encodeStreamReadResult(const StreamReadResult &result)
{
    vector<string> streams;
    for (const auto &stream : result.streams)
    {
        streams.push_back(RespSerializer::rawArray({
            RespSerializer::bulkString(stream.key),
            encodeStreamEntries(stream.entries)}));
    }
    return RespSerializer::rawArray(streams);
}
string streamIdText(const StreamID &id)
{
    return to_string(id.milliseconds) + "-" + to_string(id.sequence);
}

string encodePendingSummary(const PendingSummaryResult &result)
{
    vector<string> consumers;
    for (const auto &consumer : result.consumers)
    {
        consumers.push_back(RespSerializer::rawArray({
            RespSerializer::bulkString(consumer.first),
            RespSerializer::integer(consumer.second)}));
    }

    return RespSerializer::rawArray({
        RespSerializer::integer(result.total),
        result.smallest ? RespSerializer::bulkString(streamIdText(*result.smallest)) : RespSerializer::nullBulk(),
        result.largest ? RespSerializer::bulkString(streamIdText(*result.largest)) : RespSerializer::nullBulk(),
        RespSerializer::rawArray(consumers)});
}

string encodePendingDetails(const vector<PendingDetail> &entries)
{
    vector<string> encoded;
    for (const auto &entry : entries)
    {
        encoded.push_back(RespSerializer::rawArray({
            RespSerializer::bulkString(streamIdText(entry.id)),
            RespSerializer::bulkString(entry.consumerName),
            RespSerializer::integer(entry.idleMs),
            RespSerializer::integer(static_cast<long long>(entry.deliveryCount))}));
    }
    return RespSerializer::rawArray(encoded);
}
}

CommandDispatcher::CommandDispatcher(DataStore &dataStore) : store(dataStore)
{
    handlers["PING"] = [](const vector<string> &command)
    {
        if (command.size() == 1)
            return RespSerializer::simpleString("PONG");
        else if (command.size() == 2)
            return RespSerializer::bulkString(command[1]);
        else
        {
            string errMsg = "wrong number of arguments for 'ping' command";
            return RespSerializer::error(errMsg);
        }
    };

    handlers["ECHO"] = [](const vector<string> &command)
    {
        if (command.size() == 2)
        {
            return RespSerializer::bulkString(command[1]);
        }
        else
        {
            string errMsg = "wrong number of arguments for 'echo' command";
            return RespSerializer::error(errMsg);
        }
    };

    handlers["SET"] = [this](const vector<string> &command)
    {
        if (command.size() != 3 && command.size() != 5)
        {
            return RespSerializer::error("wrong number of arguments for 'set' command");
        }
        if (command.size() == 3)
            store.set(command[1], command[2]);
        else
        {
            string option = command[3];
            optional<chrono::steady_clock::time_point> expireAt = nullopt;

            transform(option.begin(), option.end(), option.begin(),
                      [](unsigned char c)
                      {
                          return toupper(c);
                      });
            int ttl;
            try
            {
                ttl = stoi(command[4]);
                if (ttl <= 0)
                {
                    return RespSerializer::error("invalid expire time in 'set' command");
                }
            }
            catch (...)
            {
                return RespSerializer::error("value is not an integer or out of range");
            }
            if (option == "EX")
            {
                expireAt = chrono::steady_clock::now() + chrono::seconds(ttl);
            }
            else if (option == "PX")
            {
                expireAt = chrono::steady_clock::now() + chrono::milliseconds(ttl);
            }
            else
                return RespSerializer::error("syntax error");
            store.set(command[1], command[2], expireAt);
        }
        return RespSerializer::simpleString("OK");
    };

    handlers["GET"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'get' command");
        }

        auto result = store.get(command[1]);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (!result.value)
        {
            return RespSerializer::nullBulk();
        }

        return RespSerializer::bulkString(*result.value);
    };


    handlers["INCR"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'incr' command");
        }

        auto result = store.incr(command[1]);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.invalidInteger)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        return RespSerializer::integer(result.value);
    };    handlers["DEL"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'del' command");
        }

        return RespSerializer::integer(store.del(command[1]) ? 1 : 0);
    };

    handlers["EXISTS"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'exists' command");
        }

        return RespSerializer::integer(store.exists(command[1]) ? 1 : 0);
    };

    handlers["EXPIRE"] = [this](const vector<string> &command)
    {
        if (command.size() != 3)
        {
            return RespSerializer::error("wrong number of arguments for 'expire' command");
        }

        int ttl;
        try
        {
            ttl = stoi(command[2]);
            if (ttl <= 0)
            {
                return RespSerializer::error("invalid expire time in 'expire' command");
            }
        }
        catch (...)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        if (store.expire(command[1], chrono::seconds(ttl)))
            return RespSerializer::integer(1);
        return RespSerializer::integer(0);
    };

    handlers["PEXPIRE"] = [this](const vector<string> &command)
    {
        if (command.size() != 3) return RespSerializer::error("wrong number of arguments for 'pexpire' command");
        auto ttl = parseLongLong(command[2]);
        if (!ttl) return RespSerializer::error("value is not an integer or out of range");
        if (*ttl <= 0) return RespSerializer::integer(store.del(command[1]) ? 1 : 0);
        return RespSerializer::integer(store.pexpire(command[1], chrono::milliseconds(*ttl)) ? 1 : 0);
    };
    handlers["TTL"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
            return RespSerializer::error("wrong number of arguments for 'ttl' command");

        return RespSerializer::integer(store.ttl(command[1]));
    };

    handlers["PTTL"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
            return RespSerializer::error("wrong number of arguments for 'pttl' command");

        return RespSerializer::integer(store.pttl(command[1]));
    };

    handlers["PERSIST"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
            return RespSerializer::error("wrong number of arguments for 'persist' command");

        return RespSerializer::integer(store.persist(command[1]) ? 1 : 0);
    };

    handlers["RPUSH"] = [this](const vector<string> &command)
    {
        if (command.size() < 3)
        {
            return RespSerializer::error("wrong number of arguments for 'rpush' command");
        }

        auto len = store.rpush(command[1], tailValues(command, 2));
        if (!len)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*len);
    };

    handlers["LPUSH"] = [this](const vector<string> &command)
    {
        if (command.size() < 3)
        {
            return RespSerializer::error("wrong number of arguments for 'lpush' command");
        }

        auto len = store.lpush(command[1], tailValues(command, 2));
        if (!len)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*len);
    };

    handlers["LLEN"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'llen' command");
        }

        auto len = store.llen(command[1]);
        if (!len)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*len);
    };

    handlers["LRANGE"] = [this](const vector<string> &command)
    {
        if (command.size() != 4)
        {
            return RespSerializer::error("wrong number of arguments for 'lrange' command");
        }

        auto l = parseInt(command[2]);
        auto r = parseInt(command[3]);
        if (!l || !r)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        auto range = store.lrange(command[1], *l, *r);
        if (!range)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::array(*range);
    };

    handlers["LPOP"] = [this](const vector<string> &command)
    {
        if (command.size() != 2 && command.size() != 3)
        {
            return RespSerializer::error("wrong number of arguments for 'lpop' command");
        }

        if (command.size() == 2)
        {
            auto result = store.lpop(command[1]);
            if (result.wrongType)
            {
                return RespSerializer::error(WRONG_TYPE);
            }
            if (!result.value)
            {
                return RespSerializer::nullBulk();
            }
            return RespSerializer::bulkString(*result.value);
        }

        auto count = parseCount(command[2]);
        if (!count)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        auto result = store.lpop(command[1], *count);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.nullValue)
        {
            return RespSerializer::nullArray();
        }
        return RespSerializer::array(result.values);
    };

    handlers["RPOP"] = [this](const vector<string> &command)
    {
        if (command.size() != 2 && command.size() != 3)
        {
            return RespSerializer::error("wrong number of arguments for 'rpop' command");
        }

        if (command.size() == 2)
        {
            auto result = store.rpop(command[1]);
            if (result.wrongType)
            {
                return RespSerializer::error(WRONG_TYPE);
            }
            if (!result.value)
            {
                return RespSerializer::nullBulk();
            }
            return RespSerializer::bulkString(*result.value);
        }

        auto count = parseCount(command[2]);
        if (!count)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        auto result = store.rpop(command[1], *count);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.nullValue)
        {
            return RespSerializer::nullArray();
        }
        return RespSerializer::array(result.values);
    };

    handlers["LINDEX"] = [this](const vector<string> &command)
    {
        if (command.size() != 3)
        {
            return RespSerializer::error("wrong number of arguments for 'lindex' command");
        }

        auto index = parseInt(command[2]);
        if (!index)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        auto result = store.lindex(command[1], *index);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (!result.value)
        {
            return RespSerializer::nullBulk();
        }

        return RespSerializer::bulkString(*result.value);
    };

    handlers["LINSERT"] = [this](const vector<string> &command)
    {
        if (command.size() != 5)
        {
            return RespSerializer::error("wrong number of arguments for 'linsert' command");
        }

        string position = command[2];
        transform(position.begin(), position.end(), position.begin(),
                  [](unsigned char c)
                  {
                      return toupper(c);
                  });

        if (position != "BEFORE" && position != "AFTER")
        {
            return RespSerializer::error("syntax error");
        }

        auto len = store.linsert(command[1], position, command[3], command[4]);
        if (!len)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*len);
    };

    handlers["LREM"] = [this](const vector<string> &command)
    {
        if (command.size() != 4)
        {
            return RespSerializer::error("wrong number of arguments for 'lrem' command");
        }

        auto count = parseLongLong(command[2]);
        if (!count)
        {
            return RespSerializer::error("value is not an integer or out of range");
        }

        auto removed = store.lrem(command[1], *count, command[3]);
        if (!removed)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*removed);
    };

    handlers["BLPOP"] = [this](const vector<string> &command)
    {
        if (command.size() < 3)
        {
            return RespSerializer::error("wrong number of arguments for 'blpop' command");
        }

        auto timeout = parseTimeout(command.back());
        if (!timeout)
        {
            return RespSerializer::error("timeout is not a float or out of range");
        }

        vector<string> keys(command.begin() + 1, command.end() - 1);
        auto result = store.blpop(keys, *timeout);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.timedOut)
        {
            return RespSerializer::nullArray();
        }

        return RespSerializer::array({result.key, result.value});
    };

    handlers["BRPOP"] = [this](const vector<string> &command)
    {
        if (command.size() < 3)
        {
            return RespSerializer::error("wrong number of arguments for 'brpop' command");
        }

        auto timeout = parseTimeout(command.back());
        if (!timeout)
        {
            return RespSerializer::error("timeout is not a float or out of range");
        }

        vector<string> keys(command.begin() + 1, command.end() - 1);
        auto result = store.brpop(keys, *timeout);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.timedOut)
        {
            return RespSerializer::nullArray();
        }

        return RespSerializer::array({result.key, result.value});
    };
    handlers["XADD"] = [this](const vector<string> &command)
    {
        if (command.size() < 5 || command.size() % 2 == 0)
        {
            return RespSerializer::error("wrong number of arguments for 'xadd' command");
        }

        vector<pair<string, string>> fields;
        for (size_t i = 3; i < command.size(); i += 2)
        {
            fields.push_back({command[i], command[i + 1]});
        }

        auto result = store.xadd(command[1], command[2], fields);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.invalidId)
        {
            return RespSerializer::error("Invalid stream ID specified as stream command argument");
        }
        if (result.notGreater)
        {
            return RespSerializer::error("The ID specified in XADD is equal or smaller than the target stream top item");
        }

        return RespSerializer::bulkString(result.id);
    };

    handlers["XLEN"] = [this](const vector<string> &command)
    {
        if (command.size() != 2)
        {
            return RespSerializer::error("wrong number of arguments for 'xlen' command");
        }

        auto len = store.xlen(command[1]);
        if (!len)
        {
            return RespSerializer::error(WRONG_TYPE);
        }

        return RespSerializer::integer(*len);
    };

    auto rangeHandler = [this](const vector<string> &command, bool reverse)
    {
        string commandName = reverse ? "xrevrange" : "xrange";
        if (command.size() != 4 && command.size() != 6)
        {
            return RespSerializer::error("wrong number of arguments for '" + commandName + "' command");
        }

        optional<size_t> count = nullopt;
        if (command.size() == 6)
        {
            string option = command[4];
            transform(option.begin(), option.end(), option.begin(),
                      [](unsigned char c)
                      {
                          return toupper(c);
                      });
            if (option != "COUNT")
            {
                return RespSerializer::error("syntax error");
            }

            count = parseCount(command[5]);
            if (!count)
            {
                return RespSerializer::error("value is not an integer or out of range");
            }
        }

        auto result = reverse
                          ? store.xrange(command[1], command[3], command[2], count, true)
                          : store.xrange(command[1], command[2], command[3], count, false);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.invalidId)
        {
            return RespSerializer::error("Invalid stream ID specified as stream command argument");
        }

        return encodeStreamEntries(result.entries);
    };

    handlers["XRANGE"] = [rangeHandler](const vector<string> &command)
    {
        return rangeHandler(command, false);
    };

    handlers["XREVRANGE"] = [rangeHandler](const vector<string> &command)
    {
        return rangeHandler(command, true);
    };

    handlers["XREAD"] = [this](const vector<string> &command)
    {
        if (command.size() < 4)
        {
            return RespSerializer::error("wrong number of arguments for 'xread' command");
        }

        size_t pos = 1;
        optional<chrono::milliseconds> blockTimeout = nullopt;

        while (pos < command.size())
        {
            string option = command[pos];
            transform(option.begin(), option.end(), option.begin(),
                      [](unsigned char c)
                      {
                          return toupper(c);
                      });

            if (option == "BLOCK")
            {
                if (pos + 1 >= command.size())
                {
                    return RespSerializer::error("syntax error");
                }

                auto timeout = parseCount(command[pos + 1]);
                if (!timeout)
                {
                    return RespSerializer::error("timeout is not an integer or out of range");
                }
                blockTimeout = chrono::milliseconds(*timeout);
                pos += 2;
            }
            else if (option == "STREAMS")
            {
                pos++;
                break;
            }
            else
            {
                return RespSerializer::error("syntax error");
            }
        }

        if (pos >= command.size())
        {
            return RespSerializer::error("syntax error");
        }

        size_t remaining = command.size() - pos;
        if (remaining == 0 || remaining % 2 != 0)
        {
            return RespSerializer::error("syntax error");
        }

        size_t streamCount = remaining / 2;
        vector<pair<string, string>> requests;
        for (size_t i = 0; i < streamCount; i++)
        {
            requests.push_back({command[pos + i], command[pos + streamCount + i]});
        }

        auto result = store.xread(requests, blockTimeout);
        if (result.wrongType)
        {
            return RespSerializer::error(WRONG_TYPE);
        }
        if (result.invalidId)
        {
            return RespSerializer::error("Invalid stream ID specified as stream command argument");
        }
        if (result.timedOut || result.streams.empty())
        {
            return RespSerializer::nullArray();
        }

        return encodeStreamReadResult(result);
    };
    handlers["XGROUP"] = [this](const vector<string> &command)
    {
        if (command.size() < 2)
        {
            return RespSerializer::error("wrong number of arguments for 'xgroup' command");
        }

        string subcommand = command[1];
        transform(subcommand.begin(), subcommand.end(), subcommand.begin(),
                  [](unsigned char c)
                  {
                      return toupper(c);
                  });

        if (subcommand == "CREATE")
        {
            if (command.size() != 5 && command.size() != 6)
            {
                return RespSerializer::error("wrong number of arguments for 'xgroup create' command");
            }

            bool mkstream = false;
            if (command.size() == 6)
            {
                string option = command[5];
                transform(option.begin(), option.end(), option.begin(),
                          [](unsigned char c)
                          {
                              return toupper(c);
                          });
                if (option != "MKSTREAM")
                {
                    return RespSerializer::error("syntax error");
                }
                mkstream = true;
            }

            auto result = store.xgroupCreate(command[2], command[3], command[4], mkstream);
            if (result.wrongType)
                return RespSerializer::error(WRONG_TYPE);
            if (result.invalidId)
                return RespSerializer::error("Invalid stream ID specified as stream command argument");
            if (result.noStream)
                return RespSerializer::error("The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.");
            if (result.groupExists)
                return RespSerializer::error("BUSYGROUP Consumer Group name already exists");

            return RespSerializer::simpleString("OK");
        }

        if (subcommand == "DESTROY")
        {
            if (command.size() != 4)
                return RespSerializer::error("wrong number of arguments for 'xgroup destroy' command");

            auto result = store.xgroupDestroy(command[2], command[3]);
            if (result.wrongType)
                return RespSerializer::error(WRONG_TYPE);

            return RespSerializer::integer(result.integer);
        }

        if (subcommand == "DELCONSUMER")
        {
            if (command.size() != 5)
                return RespSerializer::error("wrong number of arguments for 'xgroup delconsumer' command");

            auto result = store.xgroupDelConsumer(command[2], command[3], command[4]);
            if (result.wrongType)
                return RespSerializer::error(WRONG_TYPE);
            if (result.noGroup)
                return RespSerializer::error("NOGROUP No such consumer group");

            return RespSerializer::integer(result.integer);
        }

        if (subcommand == "SETID")
        {
            if (command.size() != 5)
                return RespSerializer::error("wrong number of arguments for 'xgroup setid' command");

            auto result = store.xgroupSetId(command[2], command[3], command[4]);
            if (result.wrongType)
                return RespSerializer::error(WRONG_TYPE);
            if (result.invalidId)
                return RespSerializer::error("Invalid stream ID specified as stream command argument");
            if (result.noGroup)
                return RespSerializer::error("NOGROUP No such consumer group");

            return RespSerializer::simpleString("OK");
        }

        return RespSerializer::error("Unknown XGROUP subcommand");
    };

    handlers["XREADGROUP"] = [this](const vector<string> &command)
    {
        if (command.size() < 7)
        {
            return RespSerializer::error("wrong number of arguments for 'xreadgroup' command");
        }

        size_t pos = 1;
        string option = command[pos];
        transform(option.begin(), option.end(), option.begin(),
                  [](unsigned char c)
                  {
                      return toupper(c);
                  });
        if (option != "GROUP" || pos + 2 >= command.size())
        {
            return RespSerializer::error("syntax error");
        }

        string groupName = command[pos + 1];
        string consumerName = command[pos + 2];
        pos += 3;

        if (pos >= command.size())
            return RespSerializer::error("syntax error");

        string streamsToken = command[pos];
        transform(streamsToken.begin(), streamsToken.end(), streamsToken.begin(),
                  [](unsigned char c)
                  {
                      return toupper(c);
                  });
        if (streamsToken != "STREAMS")
            return RespSerializer::error("syntax error");
        pos++;

        size_t remaining = command.size() - pos;
        if (remaining == 0 || remaining % 2 != 0)
            return RespSerializer::error("syntax error");

        size_t streamCount = remaining / 2;
        vector<pair<string, string>> requests;
        for (size_t i = 0; i < streamCount; i++)
        {
            requests.push_back({command[pos + i], command[pos + streamCount + i]});
        }

        auto result = store.xreadgroup(groupName, consumerName, requests);
        if (result.wrongType)
            return RespSerializer::error(WRONG_TYPE);
        if (result.invalidId)
            return RespSerializer::error("Invalid stream ID specified as stream command argument");
        if (result.noGroup)
            return RespSerializer::error("NOGROUP No such consumer group");
        if (result.streams.empty())
            return RespSerializer::nullArray();

        return encodeStreamReadResult(result);
    };

    handlers["XACK"] = [this](const vector<string> &command)
    {
        if (command.size() < 4)
        {
            return RespSerializer::error("wrong number of arguments for 'xack' command");
        }

        vector<string> ids(command.begin() + 3, command.end());
        auto result = store.xack(command[1], command[2], ids);
        if (result.wrongType)
            return RespSerializer::error(WRONG_TYPE);
        if (result.noGroup)
            return RespSerializer::error("NOGROUP No such consumer group");

        return RespSerializer::integer(result.integer);
    };

    handlers["XPENDING"] = [this](const vector<string> &command)
    {
        if (command.size() != 3 && command.size() != 6 && command.size() != 7)
        {
            return RespSerializer::error("wrong number of arguments for 'xpending' command");
        }

        if (command.size() == 3)
        {
            auto result = store.xpendingSummary(command[1], command[2]);
            if (result.wrongType)
                return RespSerializer::error(WRONG_TYPE);
            if (result.noGroup)
                return RespSerializer::error("NOGROUP No such consumer group");

            return encodePendingSummary(result);
        }

        auto count = parseCount(command[5]);
        if (!count)
            return RespSerializer::error("value is not an integer or out of range");

        optional<string> consumerName = nullopt;
        if (command.size() == 7)
            consumerName = command[6];

        auto result = store.xpendingDetails(command[1], command[2], command[3], command[4], *count, consumerName);
        if (result.wrongType)
            return RespSerializer::error(WRONG_TYPE);
        if (result.invalidId)
            return RespSerializer::error("Invalid stream ID specified as stream command argument");
        if (result.noGroup)
            return RespSerializer::error("NOGROUP No such consumer group");

        return encodePendingDetails(result.entries);
    };
    handlers["PUBLISH"] = [this](const vector<string> &command)
    {
        if (command.size() != 3) return RespSerializer::error("wrong number of arguments for 'publish' command");
        if (!pubSubBroker) return RespSerializer::error("Pub/Sub is unavailable");
        return RespSerializer::integer(pubSubBroker->publish(command[1], command[2]));
    };
    handlers["ZADD"] = [this](const vector<string> &command)
    {
        if (command.size() < 4 || command.size() % 2 != 0) return RespSerializer::error("wrong number of arguments for 'zadd' command");
        vector<pair<double, string>> members;
        for (size_t i = 2; i < command.size(); i += 2)
        {
            auto score = parseScore(command[i]);
            if (!score) return RespSerializer::error("value is not a valid float");
            members.push_back({*score, command[i + 1]});
        }
        auto result = store.zadd(command[1], members);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::integer(result.added);
    };

    handlers["ZSCORE"] = [this](const vector<string> &command)
    {
        if (command.size() != 3) return RespSerializer::error("wrong number of arguments for 'zscore' command");
        auto result = store.zscore(command[1], command[2]);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        if (!result.value) return RespSerializer::nullBulk();
        return RespSerializer::bulkString(to_string(*result.value));
    };

    handlers["ZCARD"] = [this](const vector<string> &command)
    {
        if (command.size() != 2) return RespSerializer::error("wrong number of arguments for 'zcard' command");
        bool wrongType;
        auto result = store.zcard(command[1], wrongType);
        if (wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::integer(*result);
    };

    handlers["ZRANK"] = [this](const vector<string> &command)
    {
        if (command.size() != 3) return RespSerializer::error("wrong number of arguments for 'zrank' command");
        auto result = store.zrank(command[1], command[2], false);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        return result.value ? RespSerializer::integer(*result.value) : RespSerializer::nullBulk();
    };

    handlers["ZREVRANK"] = [this](const vector<string> &command)
    {
        if (command.size() != 3) return RespSerializer::error("wrong number of arguments for 'zrevrank' command");
        auto result = store.zrank(command[1], command[2], true);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        return result.value ? RespSerializer::integer(*result.value) : RespSerializer::nullBulk();
    };

    handlers["ZRANGE"] = [this](const vector<string> &command)
    {
        if (command.size() != 4) return RespSerializer::error("wrong number of arguments for 'zrange' command");
        auto start = parseLongLong(command[2]);
        auto stop = parseLongLong(command[3]);
        if (!start || !stop) return RespSerializer::error("value is not an integer or out of range");
        auto result = store.zrange(command[1], *start, *stop, false);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::array(result.values);
    };

    handlers["ZCOUNT"] = [this](const vector<string> &command)
    {
        if (command.size() != 4) return RespSerializer::error("wrong number of arguments for 'zcount' command");
        auto minimum = parseScore(command[2]);
        auto maximum = parseScore(command[3]);
        if (!minimum || !maximum) return RespSerializer::error("min or max is not a float");
        bool wrongType;
        auto result = store.zcount(command[1], *minimum, *maximum, wrongType);
        if (wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::integer(*result);
    };

    handlers["ZREM"] = [this](const vector<string> &command)
    {
        if (command.size() < 3) return RespSerializer::error("wrong number of arguments for 'zrem' command");
        bool wrongType;
        auto result = store.zrem(command[1], tailValues(command, 2), wrongType);
        if (wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::integer(*result);
    };

    handlers["ZINCRBY"] = [this](const vector<string> &command)
    {
        if (command.size() != 4) return RespSerializer::error("wrong number of arguments for 'zincrby' command");
        auto amount = parseScore(command[2]);
        if (!amount) return RespSerializer::error("value is not a valid float");
        auto result = store.zincrby(command[1], *amount, command[3]);
        if (result.wrongType) return RespSerializer::error(WRONG_TYPE);
        return RespSerializer::bulkString(to_string(*result.value));
    };
}

string CommandDispatcher::executeCommand(const vector<string> &command)
{
    if (command.empty())
    {
        return RespSerializer::error("Empty command sent");
    }

    string commandName(command[0]);
    transform(commandName.begin(), commandName.end(), commandName.begin(),
              [](unsigned char c)
              {
                  return toupper(c);
              });

    if (commandName == "BGSAVE" && bgsaveHandler)
    {
        return bgsaveHandler();
    }
    if (commandName == "LASTSAVE" && lastsaveHandler)
    {
        return lastsaveHandler();
    }
    if (commandName == "BGREWRITEAOF" && bgrewriteaofHandler)
    {
        return bgrewriteaofHandler();
    }
    auto it = handlers.find(commandName);
    if (it == handlers.end())
    {
        return RespSerializer::error("Unknown command '" + commandName + "'");
    }

    string key = firstWriteKey(command, commandName);
    string response = it->second(command);
    if (!key.empty())
    {
        markKeyDirty(key);
    }
    if (isWriteCommand(commandName) && response.rfind("-ERR", 0) != 0 && writeObserver)
    {
        writeObserver(command);
    }
    return response;
}

bool CommandDispatcher::isWriteCommand(const string &commandName) const
{
    static const unordered_set<string> writes = {
        "SET", "DEL", "EXPIRE", "PEXPIRE", "PERSIST", "INCR",
        "RPUSH", "LPUSH", "LPOP", "RPOP", "LINSERT", "LREM",
        "XADD", "XGROUP", "XREADGROUP", "XACK",
        "ZADD", "ZREM", "ZINCRBY"};
    return writes.find(commandName) != writes.end();
}

void CommandDispatcher::setWriteObserver(function<void(const vector<string> &)> observer)
{
    writeObserver = move(observer);
}

void CommandDispatcher::setPubSubBroker(PubSubBroker *broker)
{
    pubSubBroker = broker;
}
void CommandDispatcher::setAuthManager(AuthManager *manager)
{
    authManager = manager;
}
void CommandDispatcher::setPersistenceHandlers(function<string()> bgsave, function<string()> lastsave, function<string()> bgrewriteaof)
{
    bgsaveHandler = move(bgsave);
    lastsaveHandler = move(lastsave);
    bgrewriteaofHandler = move(bgrewriteaof);
}
string CommandDispatcher::firstWriteKey(const vector<string> &command, const string &commandName) const
{
    if (!isWriteCommand(commandName) || command.size() < 2)
    {
        return "";
    }

    if (commandName == "XGROUP" && command.size() >= 3)
    {
        return command[2];
    }

    if (commandName == "XREADGROUP")
    {
        return "";
    }

    return command[1];
}

void CommandDispatcher::markKeyDirty(const string &key)
{
    auto it = watchMap.find(key);
    if (it == watchMap.end())
    {
        return;
    }

    for (int clientId : it->second)
    {
        auto clientIt = clients.find(clientId);
        if (clientIt != clients.end())
        {
            clientIt->second->dirtyWatch = true;
        }
    }
}

void CommandDispatcher::clearWatches(int clientId, ClientContext &ctx)
{
    for (const auto &key : ctx.watchedKeys)
    {
        auto it = watchMap.find(key);
        if (it != watchMap.end())
        {
            it->second.erase(clientId);
            if (it->second.empty())
            {
                watchMap.erase(it);
            }
        }
    }

    ctx.watchedKeys.clear();
    ctx.dirtyWatch = false;
}

bool CommandDispatcher::validateCommand(const vector<string> &command) const
{
    if (command.empty())
    {
        return false;
    }

    string name = command[0];
    transform(name.begin(), name.end(), name.begin(),
              [](unsigned char c)
              {
                  return toupper(c);
              });

    if (name == "SET") return command.size() == 3 || command.size() == 5;
    if (name == "GET" || name == "DEL" || name == "EXISTS" || name == "TTL" || name == "PTTL" || name == "PERSIST" || name == "INCR") return command.size() == 2;
    if (name == "EXPIRE" || name == "PEXPIRE") return command.size() == 3;
    if (name == "RPUSH" || name == "LPUSH") return command.size() >= 3;
    if (name == "LLEN") return command.size() == 2;
    if (name == "LRANGE") return command.size() == 4;
    if (name == "LPOP" || name == "RPOP") return command.size() == 2 || command.size() == 3;
    if (name == "LINDEX") return command.size() == 3;
    if (name == "LINSERT") return command.size() == 5;
    if (name == "LREM") return command.size() == 4;
    if (name == "XADD") return command.size() >= 5 && command.size() % 2 == 1;
    if (name == "XLEN") return command.size() == 2;
    if (name == "XRANGE" || name == "XREVRANGE") return command.size() == 4 || command.size() == 6;
    if (name == "XREAD") return command.size() >= 4;
    if (name == "ZADD") return command.size() >= 4 && command.size() % 2 == 0;
    if (name == "ZSCORE" || name == "ZRANK" || name == "ZREVRANK" || name == "ZINCRBY") return command.size() == 3 || (name == "ZINCRBY" && command.size() == 4);
    if (name == "ZCARD") return command.size() == 2;
    if (name == "ZRANGE" || name == "ZCOUNT") return command.size() == 4;
    if (name == "ZREM") return command.size() >= 3;
    if (name == "PING") return command.size() == 1 || command.size() == 2;
    if (name == "ECHO") return command.size() == 2;
    if (name == "MULTI" || name == "EXEC" || name == "DISCARD" || name == "UNWATCH") return command.size() == 1;
    if (name == "WATCH") return command.size() >= 2;

    return handlers.find(name) != handlers.end();
}

string CommandDispatcher::dispatch(const vector<string> &command)
{
    return executeCommand(command);
}

string CommandDispatcher::dispatch(const vector<string> &command, ClientContext &ctx, int clientId)
{
    clients[clientId] = &ctx;

    if (command.empty())
    {
        return RespSerializer::error("Empty command sent");
    }

    string commandName(command[0]);
    transform(commandName.begin(), commandName.end(), commandName.begin(),
              [](unsigned char c)
              {
                  return toupper(c);
              });

    if (commandName == "AUTH")
    {
        if (!authManager) return RespSerializer::error("AUTH is not configured");
        string user = "default";
        string password;
        if (command.size() == 2) password = command[1];
        else if (command.size() == 3) { user = command[1]; password = command[2]; }
        else return RespSerializer::error("wrong number of arguments for 'auth' command");
        if (!authManager->authenticate(user, password)) return RespSerializer::error("invalid username-password pair");
        ctx.authenticated = true;
        ctx.currentUser = user;
        return RespSerializer::simpleString("OK");
    }

    if (commandName == "ACL")
    {
        if (!authManager) return RespSerializer::error("ACL is not configured");
        if (command.size() == 2 && command[1] == "WHOAMI") return RespSerializer::bulkString(ctx.currentUser);
        if (command.size() == 3 && command[1] == "GETUSER")
        {
            const User *user = authManager->getUser(command[2]);
            if (!user) return RespSerializer::nullBulk();
            return RespSerializer::array({"flags", user->enabled ? "on" : "off", "commands", user->allowedCommands.empty() ? "allcommands" : "custom"});
        }
        return RespSerializer::error("unknown ACL subcommand");
    }

    if (authManager && authManager->isRequired() && !ctx.authenticated && commandName != "PING" && commandName != "QUIT")
    {
        return RespSerializer::error("NOAUTH Authentication required.");
    }
    if (authManager && ctx.authenticated && !authManager->checkPermission(ctx.currentUser, commandName))
    {
        return RespSerializer::error("NOPERM this user has no permissions to run the command");
    }
    if (ctx.subscribeMode && commandName != "PING" && commandName != "SUBSCRIBE" && commandName != "UNSUBSCRIBE" && commandName != "PSUBSCRIBE" && commandName != "PUNSUBSCRIBE")
    {
        return RespSerializer::error("only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING allowed in this context");
    }

    if (commandName == "SUBSCRIBE" || commandName == "PSUBSCRIBE" || commandName == "UNSUBSCRIBE" || commandName == "PUNSUBSCRIBE")
    {
        if (!pubSubBroker) return RespSerializer::error("Pub/Sub is unavailable");
        bool pattern = commandName == "PSUBSCRIBE" || commandName == "PUNSUBSCRIBE";
        bool remove = commandName == "UNSUBSCRIBE" || commandName == "PUNSUBSCRIBE";
        vector<string> names(command.begin() + 1, command.end());
        if (names.empty()) names.assign(pattern ? ctx.patterns.begin() : ctx.channels.begin(), pattern ? ctx.patterns.end() : ctx.channels.end());
        vector<string> replies;
        for (const auto &name : names)
        {
            size_t count;
            if (remove)
            {
                count = pattern ? pubSubBroker->punsubscribe(clientId, name) : pubSubBroker->unsubscribe(clientId, name);
                if (pattern) ctx.patterns.erase(name); else ctx.channels.erase(name);
            }
            else
            {
                count = pattern ? pubSubBroker->psubscribe(clientId, name) : pubSubBroker->subscribe(clientId, name);
                if (pattern) ctx.patterns.insert(name); else ctx.channels.insert(name);
            }
            replies.push_back(RespSerializer::array({pattern ? (remove ? "punsubscribe" : "psubscribe") : (remove ? "unsubscribe" : "subscribe"), name, to_string(count)}));
        }
        ctx.subscribeMode = !ctx.channels.empty() || !ctx.patterns.empty();
        return replies.size() == 1 ? replies[0] : RespSerializer::rawArray(replies);
    }
    if (commandName == "MULTI")
    {
        if (command.size() != 1)
        {
            return RespSerializer::error("wrong number of arguments for 'multi' command");
        }
        if (ctx.inTransaction)
        {
            return RespSerializer::error("MULTI calls can not be nested");
        }
        ctx.inTransaction = true;
        ctx.txError = false;
        ctx.txQueue.clear();
        return RespSerializer::simpleString("OK");
    }

    if (commandName == "DISCARD")
    {
        if (command.size() != 1)
        {
            return RespSerializer::error("wrong number of arguments for 'discard' command");
        }
        if (!ctx.inTransaction)
        {
            return RespSerializer::error("DISCARD without MULTI");
        }
        ctx.inTransaction = false;
        ctx.txError = false;
        ctx.txQueue.clear();
        clearWatches(clientId, ctx);
        return RespSerializer::simpleString("OK");
    }

    if (commandName == "EXEC")
    {
        if (command.size() != 1)
        {
            return RespSerializer::error("wrong number of arguments for 'exec' command");
        }
        if (!ctx.inTransaction)
        {
            return RespSerializer::error("EXEC without MULTI");
        }
        if (ctx.dirtyWatch)
        {
            ctx.inTransaction = false;
            ctx.txError = false;
            ctx.txQueue.clear();
            clearWatches(clientId, ctx);
            return RespSerializer::nullArray();
        }
        if (ctx.txError)
        {
            ctx.inTransaction = false;
            ctx.txError = false;
            ctx.txQueue.clear();
            clearWatches(clientId, ctx);
            return RespSerializer::error("EXECABORT Transaction discarded because of previous errors");
        }

        vector<string> replies;
        auto queued = ctx.txQueue;
        ctx.inTransaction = false;
        ctx.txQueue.clear();
        clearWatches(clientId, ctx);

        for (const auto &queuedCommand : queued)
        {
            replies.push_back(executeCommand(queuedCommand));
        }
        return RespSerializer::rawArray(replies);
    }

    if (commandName == "WATCH")
    {
        if (command.size() < 2)
        {
            return RespSerializer::error("wrong number of arguments for 'watch' command");
        }
        if (ctx.inTransaction)
        {
            return RespSerializer::error("WATCH inside MULTI is not allowed");
        }
        for (size_t i = 1; i < command.size(); i++)
        {
            ctx.watchedKeys.insert(command[i]);
            watchMap[command[i]].insert(clientId);
        }
        return RespSerializer::simpleString("OK");
    }

    if (commandName == "UNWATCH")
    {
        if (command.size() != 1)
        {
            return RespSerializer::error("wrong number of arguments for 'unwatch' command");
        }
        clearWatches(clientId, ctx);
        return RespSerializer::simpleString("OK");
    }

    if (ctx.inTransaction)
    {
        if (!validateCommand(command))
        {
            ctx.txError = true;
            return RespSerializer::error("syntax error");
        }
        ctx.txQueue.push_back(command);
        return RespSerializer::simpleString("QUEUED");
    }

    return executeCommand(command);
}

void CommandDispatcher::disconnectClient(int clientId, ClientContext &ctx)
{
    clearWatches(clientId, ctx);
    if (pubSubBroker) pubSubBroker->unsubscribeAll(clientId);
    ctx.channels.clear();
    ctx.patterns.clear();
    ctx.subscribeMode = false;
    clients.erase(clientId);
}





