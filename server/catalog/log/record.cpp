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

#include "server/catalog/log/record.hpp"

#include <algorithm>
#include <optional>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"
#include "iresearch/utils/serializer/serde.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/log/definition_io.hpp"
#include "server/catalog/operation.hpp"
#include "server/function/type_constructor.hpp"
#include "server/storage/log/log_entry.hpp"

namespace sdb::catalog {
namespace {

constexpr size_t kObjectsPerRecord = 4'096;

constexpr duckdb::field_id_t kObjects = 100;
constexpr duckdb::field_id_t kDrops = 101;
constexpr duckdb::field_id_t kOids = 102;
constexpr duckdb::field_id_t kCounters = 103;
constexpr duckdb::field_id_t kProgress = 104;
constexpr duckdb::field_id_t kUnreleased = 105;
constexpr duckdb::field_id_t kRows = 106;
constexpr duckdb::field_id_t kReleased = 107;
constexpr duckdb::field_id_t kStopped = 108;
constexpr duckdb::field_id_t kChanges = 109;

template<typename T>
void WriteField(duckdb::BinarySerializer& out, duckdb::field_id_t field,
                const char* tag, const T& value) {
  out.OnPropertyBegin(field, tag);
  irs::utils::WriteTuple(out, value);
  out.OnPropertyEnd();
}

template<typename T>
bool ReadField(duckdb::BinaryDeserializer& in, duckdb::field_id_t field,
               const char* tag, T& value) {
  const bool present = in.OnOptionalPropertyBegin(field, tag);
  if (present) {
    irs::utils::ReadTuple(in, value);
  }
  in.OnOptionalPropertyEnd(present);
  return present;
}

template<typename Write, typename... Versions>
RecordBuffer RecordOf(Write&& write, Versions&&... versions) {
  RecordWriter writer{versions...};
  write(writer);
  return std::move(writer).Finish();
}

ProgressChange WholeOf(const ProgressValue& value) {
  ProgressChange change{
    .position = value.position,
    .skip = ProgressSwap<uint64_t>{.value = value.skip},
    .enabled = ProgressSwap<bool>{.value = value.enabled},
    .assign = true,
  };
  if (value.tables) {
    change.tables = *value.tables;
  }
  return change;
}

[[noreturn]] void ThrowBrokenLog(Oid oid, std::string_view missing) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                  ERR_MSG("the WAL is damaged: ", missing, " of the object ",
                          oid, " is missing"));
}

uint64_t Forget(LogContents& contents, Oid oid) {
  const auto it = contents.objects.find(oid);
  if (it == contents.objects.end()) {
    ThrowBrokenLog(oid, "the definition");
  }
  if (const auto* tablespace = it->second->If<TablespaceDefinition>()) {
    contents.unreleased.insert_or_assign(oid, tablespace->location);
  }
  contents.objects.erase(it);
  contents.progress.erase(oid);
  const auto rows = contents.rows.find(oid);
  if (rows == contents.rows.end()) {
    return 0;
  }
  const auto file_bytes = rows->second.FileBytes();
  contents.rows.erase(rows);
  return file_bytes;
}

}  // namespace

bool RecordWriter::KnownTypes::operator()(
  const duckdb::LogicalType& type) const {
  const auto oid = type.Oid();
  const auto& object = after->Find(oid);
  if (!object || object->header.kind != Kind::Type) {
    return false;
  }
  const auto* had = before ? before->Find(oid).get() : nullptr;
  const bool is_read =
    had ? had->definition == object->definition : unread == 0 || oid < unread;
  return is_read && duckdb::TypeOf(*object).EqualsIncludingCollation(type);
}

void RecordWriter::Objects(std::span<const Object* const> objects,
                           std::span<const Oid> drops) {
  if (!objects.empty()) {
    _serializer.OnPropertyBegin(kObjects, "objects");
    _serializer.OnListBegin(objects.size());
    for (const auto* object : objects) {
      const auto& header = object->header;
      _known.unread = header.kind == Kind::Type ? header.oid : 0;
      WriteObject(_serializer, *object);
    }
    _known.unread = 0;
    _serializer.OnListEnd();
    _serializer.OnPropertyEnd();
  }
  if (!drops.empty()) {
    WriteField(_serializer, kDrops, "drops", drops);
  }
}

void RecordWriter::Changes(std::span<const ObjectChange> changes) {
  if (changes.empty()) {
    return;
  }
  _serializer.OnPropertyBegin(kChanges, "changes");
  _serializer.OnListBegin(changes.size());
  for (const auto& [before, after] : changes) {
    _serializer.WriteValue(after->header.oid);
    WriteChange(_serializer, *before, *after);
  }
  _serializer.OnListEnd();
  _serializer.OnPropertyEnd();
}

void RecordWriter::Oids(uint64_t next) {
  WriteField(_serializer, kOids, "oids", next);
}

void RecordWriter::Counters(std::span<const CounterState> counters) {
  if (!counters.empty()) {
    WriteField(_serializer, kCounters, "counters", counters);
  }
}

void RecordWriter::Progress(std::span<const ProgressState> progress) {
  if (!progress.empty()) {
    WriteField(_serializer, kProgress, "progress", progress);
  }
}

void RecordWriter::Unreleased(std::span<const UnreleasedLocation> locations) {
  if (!locations.empty()) {
    WriteField(_serializer, kUnreleased, "unreleased", locations);
  }
}

void RecordWriter::Rows(size_t count,
                        absl::FunctionRef<RelationRows(size_t)> at) {
  if (count == 0) {
    return;
  }
  _serializer.WriteList(
    kRows, "rows", count,
    [&](duckdb::BinarySerializer::List& list, duckdb::idx_t i) {
      const auto rows = at(i);
      list.WriteObject([&](duckdb::BinarySerializer& object) {
        object.WriteProperty(100, "relation", rows.relation);
        object.WriteObject(101, "delta", [&](duckdb::BinarySerializer& delta) {
          search::WriteStoreDelta(delta, _buffer, *rows.delta);
        });
      });
    });
}

void RecordWriter::Released(Oid tablespace) {
  WriteField(_serializer, kReleased, "released", tablespace);
}

void RecordWriter::Stopped(bool stopped) {
  WriteField(_serializer, kStopped, "stopped", stopped);
}

RecordBuffer RowsRecord(Oid relation, const search::StoreDelta& delta) {
  auto record = RecordOf([&](RecordWriter& writer) {
    writer.Rows(1, [&](size_t) {
      return RelationRows{.relation = relation, .delta = &delta};
    });
  });
  record.SetFileBytes(delta.file_bytes);
  return record;
}

RecordBuffer CountersRecord(std::span<const CounterState> counters) {
  return RecordOf([&](RecordWriter& writer) { writer.Counters(counters); });
}

RecordBuffer OidsRecord(uint64_t next) {
  return RecordOf([&](RecordWriter& writer) { writer.Oids(next); });
}

RecordBuffer ReleasedRecord(Oid tablespace) {
  return RecordOf([&](RecordWriter& writer) { writer.Released(tablespace); });
}

RecordBuffer StoppedRecord(bool stopped) {
  return RecordOf([&](RecordWriter& writer) { writer.Stopped(stopped); });
}

std::vector<RecordBuffer> CatalogRecords(
  const CatalogVersion& version, Tick commit,
  std::span<const UnreleasedLocation> unreleased) {
  std::vector<const Object*> objects;
  std::vector<const Object*> others;
  std::vector<CounterState> counters;
  std::vector<ProgressState> progress;
  version.ForEach([&](const ObjectPtr& object) {
    const auto& header = object->header;
    (header.kind == Kind::Type ? objects : others).push_back(object.get());
    if (header.kind == Kind::Sequence) {
      const auto& counter = object->RunningAs<Counter>();
      counters.push_back(
        {.counter = counter.GetOid(), .value = counter.Reserved()});
    } else if (header.kind == Kind::Origin ||
               header.kind == Kind::Subscription) {
      progress.push_back(
        {.object = header.oid,
         .change = WholeOf(object->RunningAs<Progress>().At(commit))});
    }
  });
  objects.append_range(others);
  std::vector<RecordBuffer> records;
  records.reserve(objects.size() / kObjectsPerRecord + 2);
  for (size_t begin = 0; begin < objects.size(); begin += kObjectsPerRecord) {
    records.push_back(RecordOf(
      [&](RecordWriter& writer) {
        writer.Objects(
          std::span{objects}.subspan(
            begin, std::min(kObjectsPerRecord, objects.size() - begin)),
          {});
      },
      nullptr, version));
  }
  if (!counters.empty() || !progress.empty() || !unreleased.empty()) {
    records.push_back(RecordOf([&](RecordWriter& writer) {
      writer.Counters(counters);
      writer.Progress(progress);
      writer.Unreleased(unreleased);
    }));
  }
  return records;
}

uint64_t ReadRecord(duckdb::ClientContext& context, LogContents& contents,
                    std::span<uint8_t> payload,
                    duckdb::StorageVersion version) {
  uint64_t file_bytes = 0;
  duckdb::MemoryStream stream{payload.data(), payload.size()};
  duckdb::BinaryDeserializer in{stream};
  if (contents.renumber_type) {
    in.Set(*contents.renumber_type);
  }
  const auto find_type = [&](Oid oid) {
    const auto it = contents.objects.find(oid);
    if (it == contents.objects.end() || it->second->header.kind != Kind::Type) {
      ThrowBrokenLog(oid, "the type");
    }
    return duckdb::TypeOf(*it->second);
  };
  in.Set(duckdb::FindType{find_type});
  in.Begin();
  in.ReadOptionalList(
    kObjects, "objects", [&](duckdb::BinaryDeserializer::List&, duckdb::idx_t) {
      auto object = ReadObject(in);
      const auto oid = object->header.oid;
      contents.objects.insert_or_assign(oid, std::move(object));
    });
  std::vector<Oid> drops;
  ReadField(in, kDrops, "drops", drops);
  for (const auto oid : drops) {
    file_bytes += Forget(contents, oid);
  }
  in.ReadOptionalList(kChanges, "changes",
                      [&](duckdb::BinaryDeserializer::List&, duckdb::idx_t) {
                        const Oid oid = in.ReadUnsignedInt32();
                        const auto it = contents.objects.find(oid);
                        if (it == contents.objects.end()) {
                          ThrowBrokenLog(oid, "the definition");
                        }
                        ReadChange(in, *it->second);
                      });
  uint64_t oids = 0;
  if (ReadField(in, kOids, "oids", oids)) {
    contents.oids = std::max(contents.oids, oids);
  }
  std::vector<CounterState> counters;
  ReadField(in, kCounters, "counters", counters);
  for (const auto& [counter, value] : counters) {
    contents.counters.insert_or_assign(counter, value);
  }
  std::vector<ProgressState> progress;
  ReadField(in, kProgress, "progress", progress);
  for (const auto& [object, change] : progress) {
    if (contents.objects.contains(object)) {
      auto& value = contents.progress[object];
      value = Apply(value, change);
    }
  }
  std::vector<UnreleasedLocation> unreleased;
  ReadField(in, kUnreleased, "unreleased", unreleased);
  for (auto& location : unreleased) {
    contents.unreleased.insert_or_assign(location.tablespace,
                                         std::move(location.path));
  }
  in.ReadOptionalList(
    kRows, "rows", [&](duckdb::BinaryDeserializer::List& list, duckdb::idx_t) {
      list.ReadObject([&](duckdb::BinaryDeserializer& object) {
        const auto relation = object.ReadProperty<Oid>(100, "relation");
        if (!contents.objects.contains(relation)) {
          ThrowBrokenLog(relation, "the definition");
        }
        object.ReadObject(101, "delta", [&](duckdb::BinaryDeserializer& delta) {
          file_bytes += search::ReplayStoreDelta(
            context, contents.rows[relation], delta, stream, version);
        });
      });
    });
  Oid released = 0;
  if (ReadField(in, kReleased, "released", released)) {
    contents.unreleased.erase(released);
  }
  contents.stopped = false;
  ReadField(in, kStopped, "stopped", contents.stopped);
  in.End();
  return file_bytes;
}

VersionPtr VersionOf(const LogContents& contents) {
  Operations operations;
  operations.reserve(contents.objects.size());
  for (const auto& [oid, object] : contents.objects) {
    operations.emplace_back(Put{object});
  }
  auto version = CatalogVersion{}.With(operations);
  for (const auto& [oid, object] : contents.objects) {
    if (const auto parent = object->header.parent;
        parent != 0 && !IsBuiltin(parent) && !version->Find(parent)) {
      ThrowBrokenLog(oid, "the parent");
    }
  }
  return version;
}

bool ChangesNothing(std::span<uint8_t> payload) {
  duckdb::MemoryStream stream{payload.data(), payload.size()};
  duckdb::BinaryDeserializer in{stream};
  in.Begin();
  const auto lacks = [&](duckdb::field_id_t field) {
    const bool present = in.OnOptionalPropertyBegin(field, "");
    in.OnOptionalPropertyEnd(present);
    return !present;
  };
  if (!lacks(kObjects) || !lacks(kDrops) || !lacks(kChanges)) {
    return false;
  }
  uint64_t oids = 0;
  ReadField(in, kOids, "oids", oids);
  return lacks(kCounters) && lacks(kProgress) && lacks(kRows);
}

}  // namespace sdb::catalog
