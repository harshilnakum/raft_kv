#pragma once

#include "raft.pb.h"
#include "raft_kv/message.h"

namespace raft_kv
{

void to_proto(const Message &message, rpc::Envelope &envelope);

bool from_proto(const rpc::Envelope &envelope, Message &message);

} // namespace raft_kv
