#include "raft_kv/state_machine.h"

namespace raft_kv
{

namespace
{

constexpr std::uint8_t snapshot_version = 1;

void write_u32(std::string &out, std::uint32_t value);
void write_u64(std::string &out, std::uint64_t value);
void write_text(std::string &out, const std::string &text);
void write_reply(std::string &out, const Reply &reply);

class Reader
{
  public:
    explicit Reader(const std::string &data) : data_(data), at_(0)
    {
    }

    bool read_u8(std::uint8_t &value);
    bool read_u32(std::uint32_t &value);
    bool read_u64(std::uint64_t &value);
    bool read_text(std::string &text);
    bool read_reply(Reply &reply);
    bool at_end() const;

  private:
    const std::string &data_;
    std::size_t at_;
};

} // namespace

Reply StateMachine::apply(const std::string &data)
{
    Reply reply;
    if (data.empty())
    {
        reply.status = Status::NoOp;
        return reply;
    }

    Command command;
    bool valid = decode_command(data, command);
    if (valid == false || command.client_id == 0 ||
        command.sequence == 0)
    {
        reply.status = Status::BadCommand;
        return reply;
    }

    auto found = sessions_.find(command.client_id);
    if (found != sessions_.end())
    {
        const Session &session = found->second;
        if (command.sequence < session.sequence)
        {
            reply.status = Status::Stale;
            return reply;
        }
        if (command.sequence == session.sequence)
        {
            reply = session.reply;
            reply.duplicate = true;
            return reply;
        }
    }

    reply = execute(command);
    Session session;
    session.sequence = command.sequence;
    session.reply = reply;
    sessions_[command.client_id] = session;
    return reply;
}

std::string StateMachine::snapshot() const
{
    std::string out;
    out.push_back(static_cast<char>(snapshot_version));
    write_u32(out, data_.size());
    for (const auto &item : data_)
    {
        write_text(out, item.first);
        write_text(out, item.second);
    }
    write_u32(out, sessions_.size());
    for (const auto &item : sessions_)
    {
        write_u64(out, item.first);
        write_u64(out, item.second.sequence);
        write_reply(out, item.second.reply);
    }
    return out;
}

bool StateMachine::restore(const std::string &data)
{
    Reader reader(data);
    std::uint8_t version = 0;
    if (reader.read_u8(version) == false ||
        version != snapshot_version)
    {
        return false;
    }

    std::map<std::string, std::string> fresh_data;
    std::uint32_t data_count = 0;
    if (reader.read_u32(data_count) == false)
    {
        return false;
    }
    for (std::uint32_t i = 0; i < data_count; i++)
    {
        std::string key;
        std::string value;
        if (reader.read_text(key) == false ||
            reader.read_text(value) == false)
        {
            return false;
        }
        if (fresh_data.count(key) != 0)
        {
            return false;
        }
        fresh_data[key] = value;
    }

    std::map<std::uint64_t, Session> fresh_sessions;
    std::uint32_t session_count = 0;
    if (reader.read_u32(session_count) == false)
    {
        return false;
    }
    for (std::uint32_t i = 0; i < session_count; i++)
    {
        std::uint64_t client_id = 0;
        Session session;
        if (reader.read_u64(client_id) == false ||
            reader.read_u64(session.sequence) == false ||
            reader.read_reply(session.reply) == false)
        {
            return false;
        }
        if (fresh_sessions.count(client_id) != 0)
        {
            return false;
        }
        fresh_sessions[client_id] = session;
    }
    if (reader.at_end() == false)
    {
        return false;
    }

    data_ = fresh_data;
    sessions_ = fresh_sessions;
    return true;
}

bool StateMachine::lookup(const std::string &key,
                          std::string &value) const
{
    auto found = data_.find(key);
    if (found == data_.end())
    {
        return false;
    }
    value = found->second;
    return true;
}

std::uint64_t
StateMachine::last_sequence(std::uint64_t client_id) const
{
    auto found = sessions_.find(client_id);
    if (found == sessions_.end())
    {
        return 0;
    }
    return found->second.sequence;
}

std::size_t StateMachine::size() const
{
    return data_.size();
}

std::size_t StateMachine::session_count() const
{
    return sessions_.size();
}

Reply StateMachine::execute(const Command &command)
{
    Reply reply;
    if (command.type == CommandType::Put)
    {
        data_[command.key] = command.value;
        return reply;
    }
    if (command.type == CommandType::Get)
    {
        auto found = data_.find(command.key);
        if (found == data_.end())
        {
            reply.status = Status::NotFound;
            return reply;
        }
        reply.value = found->second;
        return reply;
    }
    if (data_.erase(command.key) == 0)
    {
        reply.status = Status::NotFound;
    }
    return reply;
}

namespace
{

void write_u32(std::string &out, std::uint32_t value)
{
    for (int i = 0; i < 4; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
}

void write_u64(std::string &out, std::uint64_t value)
{
    for (int i = 0; i < 8; i++)
    {
        out.push_back(static_cast<char>((value >> (8 * i)) & 0xff));
    }
}

void write_text(std::string &out, const std::string &text)
{
    write_u32(out, text.size());
    out += text;
}

void write_reply(std::string &out, const Reply &reply)
{
    out.push_back(static_cast<char>(reply.status));
    char duplicate = 0;
    if (reply.duplicate)
    {
        duplicate = 1;
    }
    out.push_back(duplicate);
    write_text(out, reply.value);
}

bool Reader::read_u8(std::uint8_t &value)
{
    if (at_ + 1 > data_.size())
    {
        return false;
    }
    value = static_cast<std::uint8_t>(data_[at_]);
    at_++;
    return true;
}

bool Reader::read_u32(std::uint32_t &value)
{
    if (at_ + 4 > data_.size())
    {
        return false;
    }
    value = 0;
    for (int i = 0; i < 4; i++)
    {
        std::uint32_t byte =
            static_cast<std::uint8_t>(data_[at_ + i]);
        value |= byte << (8 * i);
    }
    at_ += 4;
    return true;
}

bool Reader::read_u64(std::uint64_t &value)
{
    if (at_ + 8 > data_.size())
    {
        return false;
    }
    value = 0;
    for (int i = 0; i < 8; i++)
    {
        std::uint64_t byte =
            static_cast<std::uint8_t>(data_[at_ + i]);
        value |= byte << (8 * i);
    }
    at_ += 8;
    return true;
}

bool Reader::read_text(std::string &text)
{
    std::uint32_t size = 0;
    if (read_u32(size) == false)
    {
        return false;
    }
    if (size > data_.size() - at_)
    {
        return false;
    }
    text = data_.substr(at_, size);
    at_ += size;
    return true;
}

bool Reader::read_reply(Reply &reply)
{
    std::uint8_t status = 0;
    std::uint8_t duplicate = 0;
    if (read_u8(status) == false || read_u8(duplicate) == false)
    {
        return false;
    }
    if (status > static_cast<std::uint8_t>(Status::NoOp) ||
        duplicate > 1)
    {
        return false;
    }
    reply.status = static_cast<Status>(status);
    reply.duplicate = duplicate == 1;
    return read_text(reply.value);
}

bool Reader::at_end() const
{
    return at_ == data_.size();
}

} // namespace

} // namespace raft_kv
