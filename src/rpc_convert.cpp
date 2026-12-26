#include "raft_kv/rpc_convert.h"

namespace raft_kv
{

namespace
{

bool type_from_proto(rpc::Envelope::Type type, MessageType &out);
rpc::Envelope::Type type_to_proto(MessageType type);

} // namespace

void to_proto(const Message &message, rpc::Envelope &envelope)
{
    envelope.Clear();
    envelope.set_type(type_to_proto(message.type));
    envelope.set_from(message.from);
    envelope.set_to(message.to);
    envelope.set_term(message.term);
    envelope.set_last_log_index(message.last_log_index);
    envelope.set_last_log_term(message.last_log_term);
    envelope.set_prev_log_index(message.prev_log_index);
    envelope.set_prev_log_term(message.prev_log_term);
    envelope.set_leader_commit(message.leader_commit);
    envelope.set_success(message.success);
    envelope.set_match_index(message.match_index);
    envelope.set_read_seq(message.read_seq);

    for (const LogEntry &entry : message.entries)
    {
        rpc::LogEntry *added = envelope.add_entries();
        added->set_index(entry.index);
        added->set_term(entry.term);
        added->set_command(entry.command);
    }

    rpc::Snapshot *snapshot = envelope.mutable_snapshot();
    snapshot->set_index(message.snapshot.index);
    snapshot->set_term(message.snapshot.term);
    snapshot->set_data(message.snapshot.data);
}

bool from_proto(const rpc::Envelope &envelope, Message &message)
{
    Message result;
    if (type_from_proto(envelope.type(), result.type) == false)
    {
        return false;
    }
    result.from = envelope.from();
    result.to = envelope.to();
    result.term = envelope.term();
    result.last_log_index = envelope.last_log_index();
    result.last_log_term = envelope.last_log_term();
    result.prev_log_index = envelope.prev_log_index();
    result.prev_log_term = envelope.prev_log_term();
    result.leader_commit = envelope.leader_commit();
    result.success = envelope.success();
    result.match_index = envelope.match_index();
    result.read_seq = envelope.read_seq();

    for (const rpc::LogEntry &entry : envelope.entries())
    {
        LogEntry copy;
        copy.index = entry.index();
        copy.term = entry.term();
        copy.command = entry.command();
        result.entries.push_back(copy);
    }

    result.snapshot.index = envelope.snapshot().index();
    result.snapshot.term = envelope.snapshot().term();
    result.snapshot.data = envelope.snapshot().data();
    message = result;
    return true;
}

namespace
{

bool type_from_proto(rpc::Envelope::Type type, MessageType &out)
{
    if (type == rpc::Envelope::REQUEST_VOTE)
    {
        out = MessageType::RequestVote;
        return true;
    }
    if (type == rpc::Envelope::REQUEST_VOTE_REPLY)
    {
        out = MessageType::RequestVoteReply;
        return true;
    }
    if (type == rpc::Envelope::APPEND_ENTRIES)
    {
        out = MessageType::AppendEntries;
        return true;
    }
    if (type == rpc::Envelope::APPEND_ENTRIES_REPLY)
    {
        out = MessageType::AppendEntriesReply;
        return true;
    }
    if (type == rpc::Envelope::INSTALL_SNAPSHOT)
    {
        out = MessageType::InstallSnapshot;
        return true;
    }
    return false;
}

rpc::Envelope::Type type_to_proto(MessageType type)
{
    if (type == MessageType::RequestVote)
    {
        return rpc::Envelope::REQUEST_VOTE;
    }
    if (type == MessageType::RequestVoteReply)
    {
        return rpc::Envelope::REQUEST_VOTE_REPLY;
    }
    if (type == MessageType::AppendEntries)
    {
        return rpc::Envelope::APPEND_ENTRIES;
    }
    if (type == MessageType::AppendEntriesReply)
    {
        return rpc::Envelope::APPEND_ENTRIES_REPLY;
    }
    return rpc::Envelope::INSTALL_SNAPSHOT;
}

} // namespace

} // namespace raft_kv
