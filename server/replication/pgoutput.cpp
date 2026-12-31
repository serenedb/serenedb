////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/replication/pgoutput.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::replication {
namespace {

std::string_view ReadTuple(irs::pg::WireReader& c) {
  PgTupleReader tuple{c.Rest()};
  while (tuple.HasNext()) {
    tuple.Next();
  }
  return c.Take(c.Left() - tuple.Left());
}

RelationMessage ReadRelation(irs::pg::WireReader& c) {
  RelationMessage m;
  m.relation_id = c.Read<uint32_t>();
  m.namespace_name = c.Text();
  m.relation_name = c.Text();
  m.replica_identity = c.Read<char>();
  const auto columns = c.Read<uint16_t>();
  m.columns.reserve(columns);
  for (uint16_t i = 0; i < columns; ++i) {
    auto& column = m.columns.emplace_back();
    column.is_key = (c.Read<char>() & 1) != 0;
    column.name = c.Text();
    if (!c.Read(column.type_oid, column.type_modifier)) [[unlikely]] {
      break;
    }
  }
  return m;
}

PgOutputMessage Decode(irs::pg::WireReader& c, bool in_stream) {
  const auto tag = c.Read<char>();
  const auto streamed_xid = [&] {
    if (in_stream) {
      c.Take(sizeof(uint32_t));
    }
  };
  switch (tag) {
    case 'B': {
      BeginMessage m;
      c.Read(m.final_lsn, m.commit_time, m.xid);
      return m;
    }
    case 'C': {
      CommitMessage m;
      c.Take(1);
      c.Read(m.commit_lsn, m.end_lsn, m.commit_time);
      return m;
    }
    case 'R':
      streamed_xid();
      return ReadRelation(c);
    case 'I': {
      streamed_xid();
      InsertMessage m;
      m.relation_id = c.Read<uint32_t>();
      if (c.Read<char>() != 'N') {
        ThrowMalformed("insert without a new tuple");
      }
      m.new_tuple = c.Rest();
      return m;
    }
    case 'U': {
      streamed_xid();
      UpdateMessage m;
      m.relation_id = c.Read<uint32_t>();
      auto kind = c.Read<char>();
      if (kind == 'K' || kind == 'O') {
        m.has_old = true;
        m.old_is_key = kind == 'K';
        m.old_tuple = ReadTuple(c);
        kind = c.Read<char>();
      }
      if (kind != 'N') {
        ThrowMalformed("update without a new tuple");
      }
      m.new_tuple = c.Rest();
      return m;
    }
    case 'D': {
      streamed_xid();
      DeleteMessage m;
      m.relation_id = c.Read<uint32_t>();
      const auto kind = c.Read<char>();
      if (kind != 'K' && kind != 'O') {
        ThrowMalformed("delete without an old tuple");
      }
      m.old_is_key = kind == 'K';
      m.old_tuple = c.Rest();
      return m;
    }
    case 'T': {
      streamed_xid();
      TruncateMessage m;
      const auto relations = c.Read<uint32_t>();
      const auto flags = c.Read<char>();
      m.cascade = (flags & 1) != 0;
      m.restart_identity = (flags & 2) != 0;
      m.relation_ids = c.ReadList<uint32_t>(relations);
      return m;
    }
    case 'Y': {
      streamed_xid();
      TypeMessage m;
      m.type_oid = c.Read<uint32_t>();
      m.namespace_name = c.Text();
      m.type_name = c.Text();
      return m;
    }
    case 'O': {
      OriginMessage m;
      m.origin_lsn = c.Read<uint64_t>();
      m.origin_name = c.Text();
      return m;
    }
    case 'M': {
      streamed_xid();
      return LogicalMessage{.transactional = (c.Read<char>() & 1) != 0};
    }
    case 'S':
      return StreamStartMessage{.xid = c.Read<uint32_t>(),
                                .first_segment = c.Read<char>() == 1};
    case 'E':
      return StreamStopMessage{};
    case 'c': {
      StreamCommitMessage m;
      m.xid = c.Read<uint32_t>();
      c.Take(1);
      c.Read(m.commit_lsn, m.end_lsn, m.commit_time);
      return m;
    }
    case 'A': {
      StreamAbortMessage m;
      c.Read(m.xid, m.subxid);
      return m;
    }
    default:
      ThrowMalformed(absl::StrCat("unsupported message type \"",
                                  std::string_view{&tag, 1}, "\""));
  }
}

}  // namespace

void ThrowMalformed(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                  ERR_MSG("invalid logical replication message: ", what));
}

uint32_t StreamedMessageXid(std::string_view payload) {
  irs::pg::WireReader message{payload};
  message.Take(1);
  const auto xid = message.Read<uint32_t>();
  if (!message.Ok()) {
    ThrowMalformed("truncated message");
  }
  return xid;
}

PgOutputMessage DecodePgOutput(std::string_view payload, bool in_stream) {
  if (payload.empty()) {
    ThrowMalformed("empty message");
  }
  irs::pg::WireReader reader{payload};
  auto message = Decode(reader, in_stream);
  if (!reader.Ok()) {
    ThrowMalformed("truncated message");
  }
  return message;
}

}  // namespace sdb::replication
