#include "raft_kv/linearizability.h"

#include <algorithm>
#include <bit>
#include <map>
#include <set>
#include <tuple>
#include <vector>

namespace raft_kv
{

namespace
{

struct KeyState
{
    bool present = false;
    std::string value;
};

using Ops = std::vector<const Operation *>;
using Seen = std::set<std::tuple<std::uint64_t, bool, std::string>>;

class Search
{
  public:
    explicit Search(const Ops &ops);

    bool run();
    std::string explain() const;

  private:
    bool visit(std::uint64_t done, const KeyState &state);
    std::uint64_t earliest_response(std::uint64_t done) const;

    const Ops &ops_;
    std::uint64_t completed_mask_;
    Seen seen_;
    std::uint64_t deepest_done_;
    int deepest_count_;
};

bool step_ok(const Operation &op, const KeyState &state,
             KeyState &next);
bool output_matches(const Operation &op, const KeyState &state);
bool earlier(const Operation *a, const Operation *b);
std::string explain_key(const std::string &key, const Ops &ops,
                        const Search &search);

} // namespace

CheckResult check_linearizable(const History &history)
{
    std::map<std::string, Ops> by_key;
    for (const Operation &op : history)
    {
        by_key[op.key].push_back(&op);
    }

    CheckResult result;
    for (auto &entry : by_key)
    {
        Ops &ops = entry.second;
        if (ops.size() > max_operations_per_key)
        {
            result.verdict = Verdict::TooLarge;
            result.key = entry.first;
            result.detail = "key " + entry.first + " has " +
                            std::to_string(ops.size()) +
                            " operations, the limit is " +
                            std::to_string(max_operations_per_key);
            return result;
        }
        std::stable_sort(ops.begin(), ops.end(), earlier);
        Search search(ops);
        if (search.run() == false)
        {
            result.verdict = Verdict::NotLinearizable;
            result.key = entry.first;
            result.detail = explain_key(entry.first, ops, search);
            return result;
        }
    }
    return result;
}

namespace
{

Search::Search(const Ops &ops)
    : ops_(ops), completed_mask_(0), deepest_done_(0),
      deepest_count_(-1)
{
    for (size_t i = 0; i < ops_.size(); i++)
    {
        if (ops_[i]->completed)
        {
            completed_mask_ |= (std::uint64_t(1) << i);
        }
    }
}

bool Search::run()
{
    return visit(0, KeyState());
}

bool Search::visit(std::uint64_t done, const KeyState &state)
{
    if ((done & completed_mask_) == completed_mask_)
    {
        return true;
    }
    int count = std::popcount(done);
    if (count > deepest_count_)
    {
        deepest_count_ = count;
        deepest_done_ = done;
    }
    auto key = std::make_tuple(done, state.present, state.value);
    if (seen_.insert(key).second == false)
    {
        return false;
    }

    std::uint64_t limit = earliest_response(done);
    for (size_t i = 0; i < ops_.size(); i++)
    {
        std::uint64_t bit = std::uint64_t(1) << i;
        if ((done & bit) != 0 || ops_[i]->invoke > limit)
        {
            continue;
        }
        KeyState next;
        if (step_ok(*ops_[i], state, next) && visit(done | bit, next))
        {
            return true;
        }
    }
    return false;
}

std::uint64_t Search::earliest_response(std::uint64_t done) const
{
    std::uint64_t best = UINT64_MAX;
    for (size_t i = 0; i < ops_.size(); i++)
    {
        std::uint64_t bit = std::uint64_t(1) << i;
        if ((done & bit) != 0 || ops_[i]->completed == false)
        {
            continue;
        }
        best = std::min(best, ops_[i]->response);
    }
    return best;
}

std::string Search::explain() const
{
    std::string text = "the longest valid order placed " +
                       std::to_string(deepest_count_) + " of " +
                       std::to_string(ops_.size()) + " operations";
    const Operation *stuck = nullptr;
    for (size_t i = 0; i < ops_.size(); i++)
    {
        std::uint64_t bit = std::uint64_t(1) << i;
        if ((deepest_done_ & bit) != 0 || ops_[i]->completed == false)
        {
            continue;
        }
        if (stuck == nullptr || ops_[i]->response < stuck->response)
        {
            stuck = ops_[i];
        }
    }
    if (stuck != nullptr)
    {
        text +=
            "; no order lets this one happen: " + describe(*stuck);
    }
    return text;
}

bool step_ok(const Operation &op, const KeyState &state,
             KeyState &next)
{
    next = state;
    if (op.completed && output_matches(op, state) == false)
    {
        return false;
    }
    if (op.type == CommandType::Put)
    {
        next.present = true;
        next.value = op.input;
    }
    else if (op.type == CommandType::Delete)
    {
        next.present = false;
        next.value.clear();
    }
    return true;
}

bool output_matches(const Operation &op, const KeyState &state)
{
    if (op.status != Status::Ok && op.status != Status::NotFound)
    {
        return false;
    }
    if (op.type == CommandType::Put)
    {
        return op.status == Status::Ok;
    }
    if (state.present == false)
    {
        return op.status == Status::NotFound;
    }
    if (op.status != Status::Ok)
    {
        return false;
    }
    if (op.type == CommandType::Get)
    {
        return op.output == state.value;
    }
    return true;
}

bool earlier(const Operation *a, const Operation *b)
{
    if (a->invoke != b->invoke)
    {
        return a->invoke < b->invoke;
    }
    if (a->client_id != b->client_id)
    {
        return a->client_id < b->client_id;
    }
    return a->sequence < b->sequence;
}

std::string explain_key(const std::string &key, const Ops &ops,
                        const Search &search)
{
    std::string text = "key " + key + " has no valid order of its " +
                       std::to_string(ops.size()) + " operations; " +
                       search.explain();
    return text;
}

} // namespace

} // namespace raft_kv
