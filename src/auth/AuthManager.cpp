#include "AuthManager.h"
#include <algorithm>
#include <cctype>

using namespace std;

AuthManager::AuthManager(const string &password)
{
    User defaultUser;
    defaultUser.username = "default";
    if (!password.empty())
    {
        defaultUser.passwords.insert(password);
        passwordRequired = true;
    }
    users[defaultUser.username] = defaultUser;
}

bool AuthManager::isRequired() const
{
    return passwordRequired;
}

bool AuthManager::authenticate(const string &username, const string &password) const
{
    auto user = users.find(username);
    return user != users.end() && user->second.enabled && user->second.passwords.find(password) != user->second.passwords.end();
}

const User *AuthManager::getUser(const string &username) const
{
    auto user = users.find(username);
    return user == users.end() ? nullptr : &user->second;
}

bool AuthManager::checkPermission(const string &username, const string &command) const
{
    const User *user = getUser(username);
    if (!user || !user->enabled) return false;
    if (user->allowedCommands.empty()) return true;

    string name = command;
    transform(name.begin(), name.end(), name.begin(), [](unsigned char value) { return toupper(value); });
    return user->allowedCommands.find(name) != user->allowedCommands.end();
}
