#include "raft_kv/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>

namespace raft_kv
{

namespace
{

bool file_exists(const std::string &path);
bool sync_parent_dir(const std::string &path);
bool write_all(int fd, const std::string &data);
bool read_all(int fd, std::string &out);
void put_u64(std::string &out, std::uint64_t value);
std::uint64_t get_u64(const std::string &buffer, std::size_t offset);
bool apply_record(const Record &record, DurableState &state);
void replay_buffer(const std::string &data, ReplayResult &result);
std::string describe_errno(const std::string &what);

} // namespace

Wal::~Wal()
{
    close();
}

void Wal::close()
{
    if (fd_ >= 0)
    {
        ::close(fd_);
        fd_ = -1;
    }
}

const std::string &Wal::last_error() const
{
    return error_;
}

ReplayResult Wal::open(const std::string &path)
{
    ReplayResult result;
    close();

    bool existed = file_exists(path);
    int flags = O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC;
    fd_ = ::open(path.c_str(), flags, 0644);
    if (fd_ < 0)
    {
        result.error = describe_errno("open " + path);
        return result;
    }

    if (!existed && !sync_parent_dir(path))
    {
        result.error = describe_errno("sync directory of " + path);
        close();
        return result;
    }

    std::string data;
    if (!read_all(fd_, data))
    {
        result.error = describe_errno("read " + path);
        close();
        return result;
    }

    replay_buffer(data, result);
    if (!result.ok)
    {
        close();
        return result;
    }

    if (result.dropped_bytes > 0)
    {
        off_t keep = static_cast<off_t>(result.valid_bytes);
        if (ftruncate(fd_, keep) != 0 || fsync(fd_) != 0)
        {
            result.ok = false;
            result.error = describe_errno("drop tail of " + path);
            close();
            return result;
        }
    }

    last_index_ = result.state.log.size();
    return result;
}

bool Wal::append_entry(const LogEntry &entry)
{
    if (entry.index != last_index_ + 1)
    {
        error_ = "entry index is not the next index";
        return false;
    }

    Record record;
    record.type = RecordType::Entry;
    put_u64(record.payload, entry.index);
    put_u64(record.payload, entry.term);
    record.payload += entry.command;
    if (!write_record(record))
    {
        return false;
    }

    last_index_ = entry.index;
    return true;
}

bool Wal::save_term_vote(std::uint64_t term, std::uint64_t voted_for)
{
    Record record;
    record.type = RecordType::TermVote;
    put_u64(record.payload, term);
    put_u64(record.payload, voted_for);
    return write_record(record);
}

bool Wal::truncate_from(std::uint64_t index)
{
    if (index < 1 || index > last_index_ + 1)
    {
        error_ = "truncate index is outside the log";
        return false;
    }

    Record record;
    record.type = RecordType::Truncate;
    put_u64(record.payload, index);
    if (!write_record(record))
    {
        return false;
    }

    last_index_ = index - 1;
    return true;
}

bool Wal::write_record(const Record &record)
{
    if (fd_ < 0)
    {
        error_ = "wal is not open";
        return false;
    }

    std::string bytes = encode_record(record);
    if (!write_all(fd_, bytes) || fsync(fd_) != 0)
    {
        error_ = describe_errno("write wal");
        close();
        return false;
    }
    return true;
}

namespace
{

void replay_buffer(const std::string &data, ReplayResult &result)
{
    std::size_t offset = 0;
    while (offset < data.size())
    {
        DecodeResult decoded = decode_record(data, offset);
        if (decoded.status == DecodeStatus::NeedMoreData)
        {
            result.tail = TailStatus::TornTail;
            break;
        }

        if (decoded.status == DecodeStatus::Corrupt)
        {
            bool is_last = offset + decoded.consumed == data.size();
            if (decoded.consumed > 0 && is_last)
            {
                result.tail = TailStatus::BadLastRecord;
                break;
            }
            result.error =
                "corrupt record at offset " + std::to_string(offset);
            return;
        }

        if (!apply_record(decoded.record, result.state))
        {
            result.error =
                "invalid record at offset " + std::to_string(offset);
            return;
        }
        offset += decoded.consumed;
    }

    result.valid_bytes = offset;
    result.dropped_bytes = data.size() - offset;
    result.ok = true;
}

bool apply_record(const Record &record, DurableState &state)
{
    const std::string &payload = record.payload;

    if (record.type == RecordType::Entry)
    {
        if (payload.size() < 16)
        {
            return false;
        }
        LogEntry entry;
        entry.index = get_u64(payload, 0);
        entry.term = get_u64(payload, 8);
        entry.command = payload.substr(16);
        if (entry.index != state.log.size() + 1)
        {
            return false;
        }
        state.log.push_back(entry);
        return true;
    }

    if (record.type == RecordType::TermVote)
    {
        if (payload.size() != 16)
        {
            return false;
        }
        state.term = get_u64(payload, 0);
        state.voted_for = get_u64(payload, 8);
        return true;
    }

    if (payload.size() != 8)
    {
        return false;
    }
    std::uint64_t from = get_u64(payload, 0);
    if (from < 1 || from > state.log.size() + 1)
    {
        return false;
    }
    auto first =
        state.log.begin() + static_cast<std::ptrdiff_t>(from - 1);
    state.log.erase(first, state.log.end());
    return true;
}

bool read_all(int fd, std::string &out)
{
    if (lseek(fd, 0, SEEK_SET) < 0)
    {
        return false;
    }

    char buffer[65536];
    while (true)
    {
        ssize_t got = read(fd, buffer, sizeof(buffer));
        if (got < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            return false;
        }
        if (got == 0)
        {
            return true;
        }
        out.append(buffer, static_cast<std::size_t>(got));
    }
}

bool write_all(int fd, const std::string &data)
{
    std::size_t done = 0;
    while (done < data.size())
    {
        ssize_t n = write(fd, data.data() + done, data.size() - done);
        if (n < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            return false;
        }
        done += static_cast<std::size_t>(n);
    }
    return true;
}

bool sync_parent_dir(const std::string &path)
{
    std::filesystem::path parent =
        std::filesystem::path(path).parent_path();
    if (parent.empty())
    {
        parent = ".";
    }

    int flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
    int dir_fd = ::open(parent.c_str(), flags);
    if (dir_fd < 0)
    {
        return false;
    }
    bool ok = fsync(dir_fd) == 0;
    ::close(dir_fd);
    return ok;
}

bool file_exists(const std::string &path)
{
    struct stat info;
    return stat(path.c_str(), &info) == 0;
}

void put_u64(std::string &out, std::uint64_t value)
{
    for (int shift = 0; shift < 64; shift += 8)
    {
        out.push_back(static_cast<char>((value >> shift) & 0xFFu));
    }
}

std::uint64_t get_u64(const std::string &buffer, std::size_t offset)
{
    std::uint64_t value = 0;
    for (int i = 7; i >= 0; i--)
    {
        std::uint8_t byte = static_cast<std::uint8_t>(
            buffer[offset + static_cast<std::size_t>(i)]);
        value = (value << 8) | byte;
    }
    return value;
}

std::string describe_errno(const std::string &what)
{
    return what + ": " + std::strerror(errno);
}

} // namespace

} // namespace raft_kv
