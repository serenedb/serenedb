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

#pragma once

#include <absl/container/btree_map.h>
#include <absl/functional/function_ref.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/serializer/binary_serializer.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/storage_version.hpp"
#include "server/catalog/directory.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/catalog/sequence.hpp"
#include "server/catalog/subscription_progress.hpp"
#include "server/catalog/version.hpp"
#include "server/storage/log/store_replay.hpp"
#include "server/storage/store_commit.hpp"

namespace sdb::catalog {

struct CounterState {
  Oid counter = 0;
  CounterValue value;
};

struct ProgressState {
  Oid object = 0;
  ProgressChange change;
};

struct RelationRows {
  Oid relation = 0;
  const search::StoreDelta* delta = nullptr;
};

struct ObjectChange {
  bool operator==(const ObjectChange&) const = default;

  const Object* before = nullptr;
  const Object* after = nullptr;
};

class RecordWriter final {
 public:
  RecordWriter() : _serializer{_buffer} { _serializer.Begin(); }
  RecordWriter(const CatalogVersion* before, const CatalogVersion& after)
    : RecordWriter{} {
    _known.before = before;
    _known.after = &after;
    _serializer.known_type.emplace(_known);
  }
  RecordWriter(const RecordWriter&) = delete;
  RecordWriter& operator=(const RecordWriter&) = delete;

  void Objects(std::span<const Object* const> objects,
               std::span<const Oid> drops);
  void Changes(std::span<const ObjectChange> changes);
  void Oids(uint64_t next);
  void Counters(std::span<const CounterState> counters);
  void Progress(std::span<const ProgressState> progress);
  void Unreleased(std::span<const UnreleasedLocation> locations);
  void Rows(size_t count, absl::FunctionRef<RelationRows(size_t)> at);
  void Released(Oid tablespace);
  void Stopped(bool stopped);

  RecordBuffer Finish() && {
    _serializer.End();
    return std::move(_buffer);
  }

 private:
  struct KnownTypes {
    bool operator()(const duckdb::LogicalType& type) const;

    const CatalogVersion* before = nullptr;
    const CatalogVersion* after = nullptr;
    Oid unread = 0;
  };

  RecordBuffer _buffer;
  duckdb::BinarySerializer _serializer;
  KnownTypes _known;
};

RecordBuffer RowsRecord(Oid relation, const search::StoreDelta& delta);
RecordBuffer CountersRecord(std::span<const CounterState> counters);
RecordBuffer OidsRecord(uint64_t next);
RecordBuffer ReleasedRecord(Oid tablespace);
RecordBuffer StoppedRecord(bool stopped);
std::vector<RecordBuffer> CatalogRecords(
  const CatalogVersion& version, Tick commit,
  std::span<const UnreleasedLocation> unreleased);

struct LogContents {
  absl::btree_map<Oid, std::shared_ptr<Object>> objects;
  irs::containers::FlatHashMap<Oid, CounterValue> counters;
  irs::containers::FlatHashMap<Oid, ProgressValue> progress;
  irs::containers::FlatHashMap<Oid, std::string> unreleased;
  irs::containers::NodeHashMap<Oid, search::StoreReplay> rows;
  std::optional<duckdb::RenumberType> renumber_type;
  uint64_t oids = 0;
  bool stopped = false;
};

uint64_t ReadRecord(duckdb::ClientContext& context, LogContents& contents,
                    std::span<uint8_t> payload, duckdb::StorageVersion version);
VersionPtr VersionOf(const LogContents& contents);
bool ChangesNothing(std::span<uint8_t> payload);

}  // namespace sdb::catalog
