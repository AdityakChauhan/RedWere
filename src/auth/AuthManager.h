#pragma once

#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

using namespace std;

struct User
{
    string username;
    unordered_set<string> passwords;
    unordered_set<string> allowedCommands;
    vector<string> keyPatterns;
    bool enabled = true;
};

class AuthManager
{
    private:
        unordered_map<string, User> users;
        bool passwordRequired = false;

    public:
        explicit AuthManager(const string &password = "");
        bool isRequired() const;
        bool authenticate(const string &username, const string &password) const;
        const User *getUser(const string &username) const;
        bool checkPermission(const string &username, const string &command) const;
};
