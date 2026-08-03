#include <iostream>
#include <server/Server.h>
using namespace std;

int main(int argc, char *argv[]) {
    cout<<"RedWas initializing...\n";

    ServerConfig config;
    for (int i = 1; i < argc; i++)
    {
        string option = argv[i];
        if (option == "--rdb-path" && i + 1 < argc)
        {
            config.rdbPath = argv[++i];
        }
        else if (option == "--rdb-interval" && i + 1 < argc)
        {
            try { config.rdbInterval = stoi(argv[++i]); }
            catch (...) { cerr<<"Invalid rdb interval\n"; return 1; }
        }
        else if (option == "--aof-path" && i + 1 < argc)
        {
            config.aofPath = argv[++i];
        }
        else if (option == "--requirepass" && i + 1 < argc)
        {
            config.requirePassword = argv[++i];
        }
        else if (option == "--port" && i + 1 < argc)
        {
            try { config.port = stoi(argv[++i]); }
            catch (...) { cerr<<"Invalid port\n"; return 1; }
        }
        else if (option == "--aof-fsync" && i + 1 < argc)
        {
            config.aofFsync = argv[++i];
            if (config.aofFsync != "always" && config.aofFsync != "everysec" && config.aofFsync != "no")
            {
                cerr<<"aof-fsync must be always, everysec, or no\n";
                return 1;
            }
        }
        else
        {
            cerr<<"Unknown or incomplete option: "<<option<<"\n";
            return 1;
        }
    }

    Server server(config);
    server.start();
    return 0;
}
