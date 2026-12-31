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

[[noreturn]] void Malformed(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                  ERR_MSG("invalid logical replication message: ", what));
}

std::string_view ReadTuple(irs::pg::WireReader& c) {
  PgTupleReader tuple{c.Rest()};
  while (tuple.HasNext()) {
    tuple.Next();
  }
  return c.Take(c.Rest().size() - tuple.Rest().size());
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
    column.type_oid = c.Read<uint32_t>();
    column.type_modifier = c.Read<int32_t>();
  }
  return m;
}

PgOutputMessage Decode(irs::pg::WireReader& c, bool in_stream) {
  const auto tag = c.Read<char>();
  const auto streamed_xid = [&] {
    if (in_stream) {
      c.Read<uint32_t>();
    }
  };
  switch (tag) {
    case 'B': {
      BeginMessage m;
      m.final_lsn = c.Read<uint64_t>();
      m.commit_time = c.Read<int64_t>();
      m.xid = c.Read<uint32_t>();
      return m;
    }
    case 'C': {
      CommitMessage m;
      c.Read<char>();
      m.commit_lsn = c.Read<uint64_t>();
      m.end_lsn = c.Read<uint64_t>();
      m.commit_time = c.Read<int64_t>();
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
        Malformed("insert without a new tuple");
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
        Malformed("update without a new tuple");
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
        Malformed("delete without an old tuple");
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
      if (c.Rest().size() / sizeof(uint32_t) < relations) {
        Malformed("truncated message");
      }
      m.relation_ids.reserve(relations);
      for (uint32_t i = 0; i < relations; ++i) {
        m.relation_ids.push_back(c.Read<uint32_t>());
      }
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
      c.Read<char>();
      m.commit_lsn = c.Read<uint64_t>();
      m.end_lsn = c.Read<uint64_t>();
      m.commit_time = c.Read<int64_t>();
      return m;
    }
    case 'A': {
      StreamAbortMessage m;
      m.xid = c.Read<uint32_t>();
      m.subxid = c.Read<uint32_t>();
      return m;
    }
    default:
      Malformed(absl::StrCat("unsupported message type \"",
                             std::string_view{&tag, 1}, "\""));
  }
}

}  // namespace

PgTupleReader::PgTupleReader(std::string_view tuple)
  : _tuple{tuple}, _count{_tuple.Read<uint16_t>()} {
  if (!_tuple.Ok()) {
    Malformed("truncated tuple");
  }
}

PgColumn PgTupleReader::Next() {
  if (_index == _count) {
    Malformed("truncated tuple");
  }
  ++_index;
  PgColumn column{.kind = static_cast<TupleColKind>(_tuple.Read<char>())};
  if (column.kind == TupleColKind::Text ||
      column.kind == TupleColKind::Binary) {
    column.data = _tuple.Take(_tuple.Read<uint32_t>());
  } else if (_tuple.Ok() && column.kind != TupleColKind::Null &&
             column.kind != TupleColKind::Unchanged) {
    Malformed("bad tuple column kind");
  }
  if (!_tuple.Ok()) {
    Malformed("truncated tuple");
  }
  return column;
}

uint32_t StreamedMessageXid(std::string_view payload) {
  irs::pg::WireReader message{payload};
  message.Take(1);
  const auto xid = message.Read<uint32_t>();
  if (!message.Ok()) {
    Malformed("truncated message");
  }
  return xid;
}

PgOutputMessage DecodePgOutput(std::string_view payload, bool in_stream) {
  if (payload.empty()) {
    Malformed("empty message");
  }
  irs::pg::WireReader reader{payload};
  auto message = Decode(reader, in_stream);
  if (!reader.Ok()) {
    Malformed("truncated message");
  }
  return message;
}

}  // namespace sdb::replication
