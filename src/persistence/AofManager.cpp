#include "AofManager.h"
#include "../dispatch/CommandDispatcher.h"
#include "../resp/RespParser.h"
#include <chrono>
#include <filesystem>
#include <fstream>

#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

using namespace std;

namespace
{
AofFsyncMode parseMode(const string &mode)
{
    if (mode == "always") return AofFsyncMode::Always;
    if (mode == "no") return AofFsyncMode::No;
    return AofFsyncMode::EverySec;
}

long long remainingMilliseconds(const optional<chrono::steady_clock::time_point> &expireAt)
{
    if (!expireAt) return -1;
    return chrono::duration_cast<chrono::milliseconds>(*expireAt - chrono::steady_clock::now()).count();
}
}

AofManager::AofManager(DataStore &dataStore, const string &path, const string &mode)
    : store(dataStore), aofPath(path), fsyncMode(parseMode(mode)) {}

AofManager::~AofManager()
{
    running = false;
    if (fsyncThread.joinable()) fsyncThread.join();

    lock_guard<mutex> lock(fileMutex);
    flushLocked();
    if (file) fclose(file);
}

bool AofManager::open()
{
    lock_guard<mutex> lock(fileMutex);
    file = fopen(aofPath.c_str(), "ab");
    if (!file) return false;

    if (fsyncMode == AofFsyncMode::EverySec)
    {
        running = true;
        fsyncThread = thread(&AofManager::fsyncLoop, this);
    }
    return true;
}

bool AofManager::fileExists() const
{
    return filesystem::exists(aofPath);
}
string AofManager::serializeCommand(const vector<string> &command) const
{
    string result = "*" + to_string(command.size()) + "\r\n";
    for (const auto &argument : command)
    {
        result += "$" + to_string(argument.size()) + "\r\n" + argument + "\r\n";
    }
    return result;
}

void AofManager::flushLocked()
{
    if (!file) return;
    // Always flush the C stdio buffer so data reaches the OS.
    fflush(file);
    // In No mode we intentionally skip the OS fsync/commit.
    if (fsyncMode == AofFsyncMode::No) return;
#ifdef _WIN32
    _commit(_fileno(file));
#else
    fsync(fileno(file));
#endif
}

void AofManager::append(const vector<string> &command)
{
    if (replaying || command.empty()) return;

    lock_guard<mutex> lock(fileMutex);
    if (!file) return;
    string encoded = serializeCommand(command);
    fwrite(encoded.data(), 1, encoded.size(), file);
    fflush(file);
    if (fsyncMode == AofFsyncMode::Always) flushLocked();
}

void AofManager::fsyncLoop()
{
    while (running)
    {
        this_thread::sleep_for(chrono::seconds(1));
        lock_guard<mutex> lock(fileMutex);
        flushLocked();
    }
}

bool AofManager::replay(CommandDispatcher &dispatcher)
{
    if (!filesystem::exists(aofPath)) return true;
    ifstream input(aofPath, ios::binary);
    if (!input) return false;

    replaying = true;
    RespParser parser;
    char buffer[4096];
    while (input.read(buffer, sizeof(buffer)) || input.gcount() > 0)
    {
        parser.feed(buffer, static_cast<size_t>(input.gcount()));
        while (parser.hasCommand()) dispatcher.dispatch(parser.nextCommand());
    }
    replaying = false;
    return true;
}

bool AofManager::writeSnapshot(const string &path)
{
    ofstream output(path, ios::binary | ios::trunc);
    if (!output) return false;

    for (const auto &item : store.snapshot())
    {
        if (holds_alternative<string>(item.second.value))
        {
            vector<string> command = {"SET", item.first, get<string>(item.second.value)};
            output << serializeCommand(command);
        }
        else if (holds_alternative<deque<string>>(item.second.value))
        {
            const auto &list = get<deque<string>>(item.second.value);
            if (!list.empty())
            {
                vector<string> command = {"RPUSH", item.first};
                command.insert(command.end(), list.begin(), list.end());
                output << serializeCommand(command);
            }
        }
        else if (holds_alternative<SortedSet>(item.second.value))
        {
            const auto &values = get<SortedSet>(item.second.value);
            for (const auto &entry : values.entries())
            {
                output << serializeCommand({"ZADD", item.first, to_string(entry.second), entry.first});
            }
        }
        else
        {
            const auto &stream = get<Stream>(item.second.value);
            if (stream.entries.empty() && stream.groups.empty())
            {
                // Preserve empty streams so they survive a restart.
                // XGROUP CREATE with MKSTREAM re-creates the key and its groups.
                // If there are no groups at all, emit a sentinel group that is
                // immediately destroyed, solely to materialise the stream key.
                output << serializeCommand({"XGROUP", "CREATE", item.first, "_sentinel_", "0", "MKSTREAM"});
                output << serializeCommand({"XGROUP", "DESTROY", item.first, "_sentinel_"});
            }
            else
            {
                for (const auto &entry : stream.entries)
                {
                    vector<string> command = {"XADD", item.first, to_string(entry.first.milliseconds) + "-" + to_string(entry.first.sequence)};
                    for (const auto &field : entry.second)
                    {
                        command.push_back(field.first);
                        command.push_back(field.second);
                    }
                    output << serializeCommand(command);
                }
                // Restore consumer groups and their last-delivered positions.
                for (const auto &[groupName, group] : stream.groups)
                {
                    string lastId = to_string(group.lastDeliveredId.milliseconds) + "-" + to_string(group.lastDeliveredId.sequence);
                    // Create group starting from 0 so all existing entries are
                    // within range, then advance its pointer.
                    output << serializeCommand({"XGROUP", "CREATE", item.first, groupName, "0"});
                    if (group.lastDeliveredId.milliseconds != 0 || group.lastDeliveredId.sequence != 0)
                        output << serializeCommand({"XGROUP", "SETID", item.first, groupName, lastId});
                }
            }
        }

        long long remaining = remainingMilliseconds(item.second.expireAt);
        if (remaining > 0)
        {
            // Use PEXPIRE to preserve millisecond-precision TTLs.
            output << serializeCommand({"PEXPIRE", item.first, to_string(remaining)});
        }
    }
    return static_cast<bool>(output);
}

bool AofManager::rewrite()
{
    lock_guard<mutex> lock(fileMutex);
    string temporary = aofPath + ".tmp";
    if (!writeSnapshot(temporary)) return false;

    if (file)
    {
        fflush(file);
        fclose(file);
        file = nullptr;
    }

    error_code error;
    filesystem::rename(temporary, aofPath, error);
    if (error)
    {
        filesystem::remove(aofPath, error);
        error.clear();
        filesystem::rename(temporary, aofPath, error);
    }
    if (error) return false;

    file = fopen(aofPath.c_str(), "ab");
    return file != nullptr;
}

bool AofManager::isReplaying() const
{
    return replaying;
}



