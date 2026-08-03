#pragma once

#include "../store/DataStore.h"
#include <atomic>
#include <cstdio>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace std;

class CommandDispatcher;

enum class AofFsyncMode
{
    Always,
    EverySec,
    No
};

class AofManager
{
    private:
        DataStore &store;
        string aofPath;
        AofFsyncMode fsyncMode;
        FILE *file = nullptr;
        mutex fileMutex;
        atomic<bool> running = false;
        atomic<bool> replaying = false;
        thread fsyncThread;

        void fsyncLoop();
        void flushLocked();
        string serializeCommand(const vector<string> &command) const;
        bool writeSnapshot(const string &path);

    public:
        AofManager(DataStore &dataStore, const string &path, const string &mode);
        ~AofManager();

        bool open();
        bool fileExists() const;
        void append(const vector<string> &command);
        bool replay(CommandDispatcher &dispatcher);
        bool rewrite();
        bool isReplaying() const;
};



