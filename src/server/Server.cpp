#include <sys/socket.h> //for socket, setsockopt
#include "Server.h"
#include <iostream>
#include <netinet/in.h> //for sockaddr_in, htons, INADDR_ANY
#include <unistd.h> //for close
#include <cstring>
#include <cerrno>
#include <thread>
#include <filesystem>
#include "../resp/RespParser.h"
#include "../serializer/RespSerializer.h"
#include "../dispatch/CommandDispatcher.h"
using namespace std;

Server::Server(const ServerConfig &config)
    : dispatcher(store),
      rdbManager(store, config.rdbPath, config.rdbInterval),
      aofManager(store, config.aofPath, config.aofFsync),
      authManager(config.requirePassword),
      listeningPort(config.port)
{
    dispatcher.setPubSubBroker(&pubSubBroker);
    dispatcher.setAuthManager(&authManager);
    pubSubBroker.setSender([this](int clientFD, const string &response)
    {
        sendResponse(clientFD, response);
    });
    dispatcher.setPersistenceHandlers(
        [this]()
        {
            thread([this]() { rdbManager.save(); }).detach();
            return RespSerializer::simpleString("Background saving started");
        },
        [this]()
        {
            return RespSerializer::integer(rdbManager.getLastSave());
        },
        [this]()
        {
            thread([this]() { aofManager.rewrite(); }).detach();
            return RespSerializer::simpleString("Background append only file rewriting started");
        });
}

bool Server::createSocket() {
    lSocketFD = socket(AF_INET, SOCK_STREAM, 0); //socket is owned by the process, if process dies -> socket disappears as all fd depending on process are closed by kernel.
    if(lSocketFD == -1) {
        cerr<<"Socket creation failed\n";
        return false;
    }
    cout<<"Socket created successfully.\n";
    cout<<"FD: "<<lSocketFD<<endl;
    return true;
}

bool Server::configureSocket() {
    int opt = 1;
    int SSockOptVal = setsockopt(lSocketFD, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    if(SSockOptVal==-1) {
        cerr<<"SO_REUSEADDR setup failed.\n";
        return false;
    }
    //equivalent to ==0
    cout<<"SO_REUSEADDR enabled successfully.\n";
    return true;
}

bool Server::bindSocket() {
    sockaddr_in serverAddr{}; //{} initialization value initializes every element to 0, makes it equivalent to memset(&serverAddr,0, sizeof(serverAddr)) as normally local variables are not initialized in c++.
            
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(listeningPort);
    serverAddr.sin_addr.s_addr = htonl(INADDR_ANY); //listen on every interface.

    int bindStatus = bind(lSocketFD, (sockaddr*)&serverAddr, sizeof(serverAddr)); //(sockaddr*) as we may use ipv4, ipv6, unixsocket etc. so we use another parent typeholder
    if(bindStatus == -1) {
        cerr<<"Binding Socket to port "<<listeningPort<<" failed: "<<strerror(errno)<<"\n";
        return false;
    }
    cout<<"Socket bound to port "<<listeningPort<<" successfully.\n";
    return true;
}

bool Server::startListening() {
    int listenStatus = listen(lSocketFD, DEFAULT_BACKLOG); // keeping 128 as backlog -> max no of connection requests that can wait before system calls accept().
    if(listenStatus == -1) {
        cerr<<"Listen on Socket failed\n";
        return false;
    }
    cout<<"Listen on Socket successfull.\n";
    return true;
}

void Server::acceptConnections() {
    while(true) { //so that we can accept multiple clients.
        int clientFD = accept(lSocketFD, nullptr, nullptr); //nullptr is client ipv4 address and client ipv4 port - we dont need these so nullptr.

        if(clientFD == -1) {
            cerr<<"Unable to setup a client socket\n";
            continue;
            //dont return, the loop continues.
        }
        cout<<"Client connected successfully.\n";
        cout<<"Client FD is: "<<clientFD<<endl; //The process owns this file descriptor and should close it, when it is done communicating with the client.
        thread t(&Server::communicate, this, clientFD);
        t.detach();
    }
}

bool Server::sendResponse(int clientFD, const string &response)
{
    lock_guard<mutex> lock(sendMutex);
    size_t sent = 0;
    while (sent < response.size())
    {
        ssize_t bytes = send(clientFD, response.data() + sent, response.size() - sent, 0);
        if (bytes <= 0) return false;
        sent += static_cast<size_t>(bytes);
    }
    return true;
}
void Server::communicate(int clientFD) {
    RespParser parser;
    ClientContext clientContext;
    clientContext.authenticated = !authManager.isRequired();

    char comBuffer[1024];
    while(true) {
        
        ssize_t recvBytes = recv(clientFD, comBuffer, sizeof(comBuffer),0);

        if(recvBytes==-1) {
            cerr<<"Error occured in receiving communication.\n";
            break;
        } 

        if(recvBytes == 0) {
            cout<<"Client closed connection.\n";
            break;
        }
        parser.feed(comBuffer, recvBytes);
        while(parser.hasCommand()) {
            auto args = parser.nextCommand();

            for(const auto &arg: args) {
                cout<<arg<<" ";
            }
            cout<<endl;
            string response= dispatcher.dispatch(args, clientContext, clientFD);
            if(!sendResponse(clientFD, response)) {
                cerr<<"Error occured in sending data.\n";
                dispatcher.disconnectClient(clientFD, clientContext);
                close(clientFD);
                cout<<"Client Disconnected.\n";
                return;
            }
            else cout<<"Data sent successfully.\n";
        }

        

        
    }
    dispatcher.disconnectClient(clientFD, clientContext);
    close(clientFD);
    cout<<"Client Disconnected.\n";
}

void Server::start() {
    // AOF is newer than the snapshot, so it has startup priority.
    bool restoredFromRdb = false;
    if (aofManager.fileExists())
    {
        if (!aofManager.replay(dispatcher))
        {
            cerr << "FATAL: AOF replay failed — refusing to start with incomplete data.\n";
            return;
        }
    }
    else
    {
        if (!rdbManager.load())
        {
            cerr << "FATAL: RDB load failed — refusing to start with incomplete data.\n";
            return;
        }
        restoredFromRdb = true;
    }

    if (!aofManager.open())
    {
        cerr << "FATAL: Could not open AOF file for writing — persistence is disabled. Refusing to start.\n";
        return;
    }

    // Seed a newly created AOF so later startup does not lose RDB-restored keys.
    if (restoredFromRdb)
    {
        if (!aofManager.rewrite())
        {
            cerr << "FATAL: Failed to write initial AOF from RDB snapshot. Refusing to start.\n";
            return;
        }
    }

    dispatcher.setWriteObserver([this](const vector<string> &command)
    {
        aofManager.append(command);
    });
    rdbManager.start();
    if(!createSocket()) return;
    if(!configureSocket()) return;
    if(!bindSocket()) return;
    if(!startListening()) return;
    acceptConnections();
}
