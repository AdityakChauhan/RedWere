#pragma once

#include "../store/DataStore.h"
#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <thread>

using namespace std;

class RdbManager
{
    private:
        DataStore &store;
        string rdbPath;
        int rdbInterval;
        atomic<bool> running = false;
        thread saveThread;
        mutex saveMutex;
        atomic<long long> lastSave = 0;

        void backgroundSave();

    public:
        RdbManager(DataStore &dataStore, const string &path, int interval);
        ~RdbManager();

        bool save();
        bool load();
        void start();
        long long getLastSave() const;
};
