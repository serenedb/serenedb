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

#include "search/conflict_arbiter.h"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/container/inlined_vector.h>
#include <absl/hash/hash.h>

#include <algorithm>
#include <iresearch/utils/containers/reserve.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <utility>

namespace sdb::search {

void ThrowProposedTwice() {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_CARDINALITY_VIOLATION),
    ERR_MSG("ON CONFLICT DO UPDATE command cannot affect row a second time"),
    ERR_HINT("Ensure that no rows proposed for insertion within the same "
             "command have duplicate constrained values."));
}

bool ProposedKeys::Shard::Insert(std::string_view key, size_t hash) {
  const auto [it, inserted] = keys.insert({
    .key = duckdb::string_t{key},
    .hash = hash,
  });
  if (inserted) {
    absl::Cleanup erase = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
      keys.erase(it);
    };
    it->key = heap.AddBlob(key.data(), key.size());
    std::move(erase).Cancel();
  }
  return inserted;
}

bool ProposedKeys::Contains(const HashedKey& key) const {
  const auto& shard = _shards[ShardIndex(key.hash)];
  absl::ReaderMutexLock lock{&shard.mutex};
  return shard.keys.contains(key);
}

ConflictArbiter::ConflictArbiter(duckdb::ClientContext& context,
                                 const StoreWrites& w,
                                 const StoreVersion& reader,
                                 std::span<const irs::field_id> fields)
  : _context{context}, _w{w} {
  _arbiters.reserve(fields.size());
  for (const auto& spec : w.Keys()) {
    if (spec.kind != KeyKind::Unique ||
        !absl::c_linear_search(fields, spec.key.field)) {
      continue;
    }
    auto& arbiter = _arbiters.emplace_back(Arbiter{
      .field = spec.key.field,
      .key = spec.key,
      .held = KeyProbe{spec.key.field},
      .proposed = std::make_unique<ProposedKeys>(),
    });
    arbiter.key.types = spec.types;
    reader.Open();
    for (uint32_t i = 0; i < reader.Segments().size(); ++i) {
      arbiter.held.Add({.id = i, .sub = reader.Segments()[i]});
    }
  }
  for (const auto& segment : reader.Segments()) {
    _probed.insert(segment.Id());
  }
  if (w.keyed_rows == 0 || w.keyed_generation != w.rows_generation) {
    return;
  }
  const auto rows_id = OwnRowsId(w.rows_generation);
  for (uint32_t i = 0; i < reader.Segments().size(); ++i) {
    if (reader.Segments()[i].Id() == rows_id) {
      _own.emplace(OwnRows{
        .index = i,
        .docs = static_cast<irs::doc_id_t>(w.keyed_rows),
        .removed = reader.Segments()[i].Deleted(),
        .generation = w.keyed_generation,
      });
      return;
    }
  }
}

const ProposedKeys* ConflictArbiter::Proposed(irs::field_id field) const {
  const auto it = absl::c_find_if(
    _arbiters, [&](const Arbiter& arbiter) { return arbiter.field == field; });
  return it == _arbiters.end() ? nullptr : it->proposed.get();
}

void ConflictArbiter::Encode(duckdb::DataChunk& chunk,
                             std::span<const connector::ColumnId> column_ids,
                             Scratch& scratch) const {
  const auto count = chunk.size();
  const auto width = _arbiters.size();
  if (scratch.encoders.empty()) {
    scratch.encoders.reserve(width);
    for (const auto& arbiter : _arbiters) {
      scratch.encoders.emplace_back(_context, arbiter.key);
    }
  }
  scratch.keys.assign(count * width, {});
  scratch.hashes.resize(count * width);
  for (size_t a = 0; a != width; ++a) {
    const auto values =
      scratch.encoders[a].Encode(chunk, column_ids).Values<duckdb::string_t>();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (const auto entry = values[row]; entry.IsValid()) {
        const auto& value = entry.GetValue();
        const auto key = value.AsView();
        scratch.keys[row * width + a] = key;
        scratch.hashes[row * width + a] = absl::HashOf(key);
      }
    }
  }
}

void ConflictArbiter::ForEachHolder(
  Scratch& scratch, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)> visit)
  const {
  std::optional<absl::ReaderMutexLock> lock;
  bool own = false;
  if (_own) {
    lock.emplace(&_w.mutex);
    own = _w.keyed_generation == _own->generation;
  }
  const auto width = _arbiters.size();
  std::bitset<STANDARD_VECTOR_SIZE> found;
  auto& rows = scratch.rows;
  auto& sorted = scratch.sorted;
  for (size_t a = 0; a != width; ++a) {
    const auto& arbiter = _arbiters[a];
    rows.clear();
    for (duckdb::idx_t row = 0; row != count; ++row) {
      if (const auto key = scratch.keys[row * width + a];
          !found[row] && key.data()) {
        rows.emplace_back(key, row);
      }
    }
    absl::c_sort(rows);
    sorted.clear();
    irs::containers::ReserveMore(sorted, rows.size());
    for (const auto& [key, row] : rows) {
      sorted.push_back(key);
    }
    arbiter.held.ForEachSorted(
      sorted, scratch.rest, [&](size_t i, const KeyHolder& holder) {
        if (const auto row = rows[i].second; !found[row]) {
          found.set(row);
          visit(row, holder);
        }
      });
    if (!own) {
      continue;
    }
    for (const auto& [key, row] : rows) {
      if (found[row]) {
        continue;
      }
      _w.buffered_keys.ForEach(arbiter.field, key, [&](irs::doc_id_t doc) {
        if (doc >= _own->docs ||
            (_own->removed && _own->removed->Contains(doc))) {
          return true;
        }
        found.set(row);
        visit(row, KeyHolder{.segment = _own->index, .doc = doc});
        return false;
      });
    }
  }
}

bool ConflictArbiter::Propose(const Scratch& scratch, duckdb::idx_t row) {
  const auto width = _arbiters.size();
  absl::InlinedVector<ProposedKeys::Shard*, 4> shards;
  for (size_t a = 0; a != width; ++a) {
    if (const auto at = row * width + a; scratch.keys[at].data()) {
      shards.push_back(&_arbiters[a].proposed->Of(scratch.hashes[at]));
    }
  }
  absl::c_sort(shards);
  shards.erase(std::ranges::unique(shards).begin(), shards.end());
  for (auto* shard : shards) {
    shard->mutex.lock();
  }
  absl::Cleanup unlock = [&] ABSL_NO_THREAD_SAFETY_ANALYSIS {
    for (auto* shard : shards) {
      shard->mutex.unlock();
    }
  };
  for (size_t a = 0; a != width; ++a) {
    const auto at = row * width + a;
    const auto key = scratch.keys[at];
    if (key.data() && _arbiters[a]
                        .proposed->Of(scratch.hashes[at])
                        .keys.contains(HashedKey{
                          .key = duckdb::string_t{key},
                          .hash = scratch.hashes[at],
                        })) {
      return false;
    }
  }
  for (size_t a = 0; a != width; ++a) {
    if (const auto at = row * width + a; scratch.keys[at].data()) {
      _arbiters[a]
        .proposed->Of(scratch.hashes[at])
        .Insert(scratch.keys[at], scratch.hashes[at]);
    }
  }
  return true;
}

void ConflictArbiter::ProposeByShard(
  Scratch& scratch, size_t arbiter,
  const std::bitset<STANDARD_VECTOR_SIZE>& skip, duckdb::idx_t count,
  absl::FunctionRef<void(duckdb::idx_t row, bool inserted)> proposed) {
  const auto width = _arbiters.size();
  const auto proposes = [&](duckdb::idx_t row) {
    return !skip[row] && scratch.keys[row * width + arbiter].data();
  };
  const auto shard_of = [&](duckdb::idx_t row) {
    return ProposedKeys::ShardIndex(scratch.hashes[row * width + arbiter]);
  };
  std::array<uint32_t, ProposedKeys::kShards + 1> starts{};
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (proposes(row)) {
      ++starts[shard_of(row) + 1];
    }
  }
  for (size_t s = 1; s != starts.size(); ++s) {
    starts[s] += starts[s - 1];
  }
  auto& rows = scratch.by_shard;
  rows.resize(starts.back());
  auto next = starts;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (proposes(row)) {
      rows[next[shard_of(row)]++] = static_cast<uint16_t>(row);
    }
  }
  auto& keys = *_arbiters[arbiter].proposed;
  for (size_t s = 0; s != ProposedKeys::kShards; ++s) {
    if (starts[s] == starts[s + 1]) {
      continue;
    }
    auto& shard = keys.At(s);
    absl::MutexLock lock{&shard.mutex};
    for (auto i = starts[s]; i != starts[s + 1]; ++i) {
      const auto at = rows[i] * width + arbiter;
      proposed(rows[i], shard.Insert(scratch.keys[at], scratch.hashes[at]));
    }
  }
}

duckdb::idx_t ConflictArbiter::Admit(
  duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
  duckdb::SelectionVector& kept, Scratch& scratch) {
  const auto count = chunk.size();
  Encode(chunk, column_ids, scratch);
  std::bitset<STANDARD_VECTOR_SIZE> held;
  ForEachHolder(scratch, count,
                [&](duckdb::idx_t row, const KeyHolder&) { held.set(row); });
  std::bitset<STANDARD_VECTOR_SIZE> admit;
  if (_arbiters.size() == 1) {
    for (duckdb::idx_t row = 0; row != count; ++row) {
      admit[row] = !held[row] && !scratch.keys[row].data();
    }
    ProposeByShard(
      scratch, 0, held, count,
      [&](duckdb::idx_t row, bool inserted) { admit[row] = inserted; });
  } else {
    for (duckdb::idx_t row = 0; row != count; ++row) {
      admit[row] = !held[row] && Propose(scratch, row);
    }
  }
  duckdb::idx_t admitted = 0;
  for (duckdb::idx_t row = 0; row != count; ++row) {
    if (admit[row]) {
      kept.set_index(admitted++, row);
    }
  }
  return admitted;
}

void ConflictArbiter::Replace(
  duckdb::DataChunk& chunk, std::span<const connector::ColumnId> column_ids,
  absl::FunctionRef<void(duckdb::idx_t row, const KeyHolder& holder)> replaced,
  Scratch& scratch) {
  const auto count = chunk.size();
  Encode(chunk, column_ids, scratch);
  auto& holders = scratch.holders;
  holders.clear();
  ForEachHolder(scratch, count,
                [&](duckdb::idx_t row, const KeyHolder& holder) {
                  holders.emplace_back(row, holder);
                });
  for (size_t a = 0; a != _arbiters.size(); ++a) {
    ProposeByShard(scratch, a, {}, count, [](duckdb::idx_t, bool inserted) {
      if (!inserted) {
        ThrowProposedTwice();
      }
    });
  }
  for (const auto& [row, holder] : holders) {
    replaced(row, holder);
  }
}

}  // namespace sdb::search
