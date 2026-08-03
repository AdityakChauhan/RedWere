#include "SortedSet.h"
#include <algorithm>
#include <iterator>

using namespace std;

bool SortedSet::add(const string &member, double score)
{
    auto existing = scores.find(member);
    bool added = existing == scores.end();
    if (!added)
    {
        if (existing->second == score) return false;
        ordered.erase({existing->second, member});
        existing->second = score;
    }
    else
    {
        scores[member] = score;
    }

    ordered[{score, member}] = monostate{};
    return added;
}

bool SortedSet::remove(const string &member)
{
    auto existing = scores.find(member);
    if (existing == scores.end()) return false;
    ordered.erase({existing->second, member});
    scores.erase(existing);
    return true;
}

double SortedSet::increment(const string &member, double amount)
{
    double value = amount;
    auto existing = scores.find(member);
    if (existing != scores.end()) value += existing->second;
    add(member, value);
    return value;
}

optional<double> SortedSet::score(const string &member) const
{
    auto existing = scores.find(member);
    if (existing == scores.end()) return nullopt;
    return existing->second;
}

optional<size_t> SortedSet::rank(const string &member, bool reverse) const
{
    auto existing = scores.find(member);
    if (existing == scores.end()) return nullopt;
    auto position = ordered.find({existing->second, member});
    size_t index = static_cast<size_t>(distance(ordered.begin(), position));
    return reverse ? ordered.size() - index - 1 : index;
}

vector<string> SortedSet::range(long long start, long long stop, bool reverse) const
{
    vector<string> result;
    long long length = static_cast<long long>(ordered.size());
    if (start < 0) start += length;
    if (stop < 0) stop += length;
    start = max(0LL, start);
    stop = min(length - 1, stop);
    if (start > stop || start >= length) return result;

    for (long long i = start; i <= stop; i++)
    {
        long long index = reverse ? length - i - 1 : i;
        auto it = ordered.begin();
        advance(it, index);
        result.push_back(it->first.second);
    }
    return result;
}

size_t SortedSet::count(double minimum, double maximum) const
{
    size_t result = 0;
    for (auto it = ordered.lower_bound({minimum, ""}); it != ordered.end() && it->first.first <= maximum; ++it)
    {
        result++;
    }
    return result;
}

size_t SortedSet::size() const
{
    return scores.size();
}

vector<pair<string, double>> SortedSet::entries() const
{
    vector<pair<string, double>> result;
    for (const auto &entry : ordered) result.push_back({entry.first.second, entry.first.first});
    return result;
}

