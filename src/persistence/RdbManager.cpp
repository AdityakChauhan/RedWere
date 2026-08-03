#include "RdbManager.h"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <thread>

using namespace std;

namespace
{
const string RDB_MAGIC = "REDWAS13";
const uint8_t RDB_STRING = 0;
const uint8_t RDB_EXPIRE_MS = 1;
const uint8_t RDB_ZSET = 2;
const uint8_t RDB_EOF = 255;

uint64_t crc64(const string &data)
{
    uint64_t crc = 0;
    for (unsigned char byte : data)
    {
        crc ^= static_cast<uint64_t>(byte) << 56;
        for (int bit = 0; bit < 8; bit++)
            crc = (crc & (uint64_t(1) << 63)) ? (crc << 1) ^ 0x42F0E1EBA9EA3693ULL : crc << 1;
    }
    return crc;
}

void appendUint32(string &data, uint32_t value)
{
    for (int i = 0; i < 4; i++) data.push_back(static_cast<char>((value >> (i * 8)) & 0xff));
}

void appendUint64(string &data, uint64_t value)
{
    for (int i = 0; i < 8; i++) data.push_back(static_cast<char>((value >> (i * 8)) & 0xff));
}

bool readUint32(const string &data, size_t &pos, uint32_t &value)
{
    if (pos + 4 > data.size()) return false;
    value = 0;
    for (int i = 0; i < 4; i++) value |= static_cast<uint32_t>(static_cast<unsigned char>(data[pos++])) << (i * 8);
    return true;
}

bool readUint64(const string &data, size_t &pos, uint64_t &value)
{
    if (pos + 8 > data.size()) return false;
    value = 0;
    for (int i = 0; i < 8; i++) value |= static_cast<uint64_t>(static_cast<unsigned char>(data[pos++])) << (i * 8);
    return true;
}

void appendString(string &data, const string &value)
{
    appendUint32(data, static_cast<uint32_t>(value.size()));
    data += value;
}

bool readString(const string &data, size_t &pos, string &value)
{
    uint32_t length;
    if (!readUint32(data, pos, length) || pos + length > data.size()) return false;
    value.assign(data.data() + pos, length);
    pos += length;
    return true;
}

void appendDouble(string &data, double value)
{
    uint64_t bits;
    memcpy(&bits, &value, sizeof(bits));
    appendUint64(data, bits);
}

bool readDouble(const string &data, size_t &pos, double &value)
{
    uint64_t bits;
    if (!readUint64(data, pos, bits)) return false;
    memcpy(&value, &bits, sizeof(value));
    return true;
}
}

RdbManager::RdbManager(DataStore &dataStore, const string &path, int interval)
    : store(dataStore), rdbPath(path), rdbInterval(interval) {}

RdbManager::~RdbManager()
{
    running = false;
    if (saveThread.joinable()) saveThread.join();
}

bool RdbManager::save()
{
    lock_guard<mutex> lock(saveMutex);
    string data = RDB_MAGIC;
    auto steadyNow = chrono::steady_clock::now();
    auto wallNow = chrono::system_clock::now();

    for (const auto &item : store.snapshot())
    {
        if (!holds_alternative<string>(item.second.value) && !holds_alternative<SortedSet>(item.second.value)) continue;

        if (item.second.expireAt)
        {
            auto remaining = chrono::duration_cast<chrono::milliseconds>(*item.second.expireAt - steadyNow).count();
            if (remaining <= 0) continue;
            data.push_back(static_cast<char>(RDB_EXPIRE_MS));
            auto expiry = chrono::duration_cast<chrono::milliseconds>((wallNow + chrono::milliseconds(remaining)).time_since_epoch()).count();
            appendUint64(data, static_cast<uint64_t>(expiry));
        }

        if (holds_alternative<string>(item.second.value))
        {
            data.push_back(static_cast<char>(RDB_STRING));
            appendString(data, item.first);
            appendString(data, get<string>(item.second.value));
        }
        else
        {
            data.push_back(static_cast<char>(RDB_ZSET));
            appendString(data, item.first);
            auto entries = get<SortedSet>(item.second.value).entries();
            appendUint32(data, static_cast<uint32_t>(entries.size()));
            for (const auto &entry : entries)
            {
                appendString(data, entry.first);
                appendDouble(data, entry.second);
            }
        }
    }

    data.push_back(static_cast<char>(RDB_EOF));
    appendUint64(data, crc64(data));

    filesystem::path output(rdbPath);
    filesystem::path temporary = output;
    temporary += ".tmp";
    ofstream file(temporary, ios::binary | ios::trunc);
    if (!file) return false;
    file.write(data.data(), static_cast<streamsize>(data.size()));
    file.close();
    if (!file) return false;

    error_code error;
    filesystem::rename(temporary, output, error);
    if (error)
    {
        filesystem::remove(output, error);
        error.clear();
        filesystem::rename(temporary, output, error);
    }
    if (error) return false;

    lastSave = chrono::duration_cast<chrono::seconds>(chrono::system_clock::now().time_since_epoch()).count();
    return true;
}

bool RdbManager::load()
{
    if (!filesystem::exists(rdbPath)) return true;
    ifstream file(rdbPath, ios::binary);
    string data((istreambuf_iterator<char>(file)), istreambuf_iterator<char>());
    if (data.size() < RDB_MAGIC.size() + 9 || data.compare(0, RDB_MAGIC.size(), RDB_MAGIC) != 0) return false;

    size_t checksumPos = data.size() - 8;
    size_t checkPos = checksumPos;
    uint64_t storedChecksum;
    if (!readUint64(data, checkPos, storedChecksum) || storedChecksum != crc64(data.substr(0, checksumPos))) return false;

    size_t pos = RDB_MAGIC.size();
    while (pos < checksumPos)
    {
        optional<chrono::milliseconds> ttl = nullopt;
        bool expired = false;
        uint8_t marker = static_cast<uint8_t>(data[pos++]);
        if (marker == RDB_EOF) return pos == checksumPos;
        if (marker == RDB_EXPIRE_MS)
        {
            uint64_t expiry;
            if (!readUint64(data, pos, expiry) || pos >= checksumPos) return false;
            auto now = chrono::duration_cast<chrono::milliseconds>(chrono::system_clock::now().time_since_epoch()).count();
            if (expiry > static_cast<uint64_t>(now)) ttl = chrono::milliseconds(expiry - now);
            else expired = true;
            marker = static_cast<uint8_t>(data[pos++]);
        }

        string key;
        if (!readString(data, pos, key)) return false;
        if (marker == RDB_STRING)
        {
            string value;
            if (!readString(data, pos, value)) return false;
            if (!expired && ttl) store.set(key, value, chrono::steady_clock::now() + *ttl);
            else if (!expired) store.set(key, value);
        }
        else if (marker == RDB_ZSET)
        {
            uint32_t count;
            if (!readUint32(data, pos, count)) return false;
            vector<pair<double, string>> members;
            for (uint32_t i = 0; i < count; i++)
            {
                string member;
                double score;
                if (!readString(data, pos, member) || !readDouble(data, pos, score)) return false;
                members.push_back({score, member});
            }
            if (expired)
            {
                continue;
            }
            if (ttl)
            {
                auto result = store.zadd(key, members);
                if (result.wrongType) return false;
                store.pexpire(key, *ttl);
            }
            else if (!members.empty())
            {
                auto result = store.zadd(key, members);
                if (result.wrongType) return false;
            }
        }
        else return false;
    }
    return false;
}

void RdbManager::backgroundSave()
{
    while (running)
    {
        this_thread::sleep_for(chrono::seconds(rdbInterval));
        if (running) save();
    }
}

void RdbManager::start()
{
    if (rdbInterval <= 0 || running.exchange(true)) return;
    saveThread = thread(&RdbManager::backgroundSave, this);
}

long long RdbManager::getLastSave() const
{
    return lastSave;
}

