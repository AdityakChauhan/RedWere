#pragma once

#include <map>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

using namespace std;

class SortedSet
{
    private:
        unordered_map<string, double> scores;
        map<pair<double, string>, monostate> ordered;

    public:
        bool add(const string &member, double score);
        bool remove(const string &member);
        double increment(const string &member, double amount);
        optional<double> score(const string &member) const;
        optional<size_t> rank(const string &member, bool reverse) const;
        vector<string> range(long long start, long long stop, bool reverse) const;
        size_t count(double minimum, double maximum) const;
        size_t size() const;
        vector<pair<string, double>> entries() const;
};
