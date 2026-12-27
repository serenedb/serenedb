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

#include "iresearch/formats/column/column_patch.hpp"

#include <absl/algorithm/container.h>

#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/main/config.hpp>

#include "iresearch/formats/column/codecs/registry.hpp"
#include "iresearch/formats/column/hot_column_reader.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace irs {

template<typename Visit>
void ColumnPatch::ForEach(uint64_t first, uint64_t last,
                          const Visit& visit) const {
  const auto first_group = first >> (kChunkShift + kGroupShift);
  auto it = absl::c_lower_bound(
    _groups, first_group,
    [](const auto& entry, uint64_t group) { return entry.first < group; });
  for (; it != _groups.end(); ++it) {
    const uint64_t group_row = it->first << (kChunkShift + kGroupShift);
    if (group_row >= last) {
      return;
    }
    for (size_t c = 0; c < kGroupChunks; ++c) {
      const auto* chunk = it->second->chunks[c].get();
      const uint64_t chunk_row = group_row + (uint64_t{c} << kChunkShift);
      if (!chunk || chunk_row + kChunkRows <= first) {
        continue;
      }
      if (chunk_row >= last) {
        return;
      }
      const auto& offsets = chunk->offsets;
      for (size_t i = 0; i < offsets.size(); ++i) {
        const uint64_t row = chunk_row + offsets[i];
        if (row >= last) {
          return;
        }
        if (row >= first) {
          visit(row, *chunk, i);
        }
      }
    }
  }
}

namespace {

constexpr uint32_t kGroupRowShift =
  ColumnPatch::kChunkShift + ColumnPatch::kGroupShift;

struct Pick {
  const duckdb::Vector* source;
  duckdb::idx_t index;
};

uint64_t ChunkBytes(const ColumnPatch::Chunk& chunk) {
  return chunk.values.GetAllocationSize() +
         chunk.offsets.size() * sizeof(uint16_t);
}

std::shared_ptr<ColumnPatch::Chunk> MergeChunk(const duckdb::LogicalType& type,
                                               const ColumnPatch::Chunk* old,
                                               uint64_t chunk_row,
                                               std::span<const uint64_t> rows,
                                               const duckdb::Vector& values,
                                               duckdb::idx_t values_at) {
  const size_t old_count = old ? old->offsets.size() : 0;
  size_t count = 0;
  for (size_t a = 0, b = 0; a < old_count || b < rows.size(); ++count) {
    const bool take_new =
      b < rows.size() &&
      (a == old_count || rows[b] - chunk_row <= old->offsets[a]);
    if (take_new) {
      if (a < old_count && rows[b] - chunk_row == old->offsets[a]) {
        ++a;
      }
      ++b;
    } else {
      ++a;
    }
  }
  auto chunk = std::make_shared<ColumnPatch::Chunk>(type, count);
  chunk->offsets.reserve(count);
  std::array<duckdb::sel_t, ColumnPatch::kChunkRows> picked;
  const duckdb::Vector* source = nullptr;
  size_t run = 0;
  const auto flush = [&] {
    if (run != 0) {
      chunk->values.Append(
        *source, duckdb::SelectionVector{picked.data(), picked.size()}, run);
      run = 0;
    }
  };
  const auto pick = [&](const duckdb::Vector& from, duckdb::idx_t index) {
    if (source != &from) {
      flush();
      source = &from;
    }
    picked[run++] = static_cast<duckdb::sel_t>(index);
  };
  for (size_t a = 0, b = 0; a < old_count || b < rows.size();) {
    const bool take_new =
      b < rows.size() &&
      (a == old_count || rows[b] - chunk_row <= old->offsets[a]);
    if (take_new) {
      if (a < old_count && rows[b] - chunk_row == old->offsets[a]) {
        ++a;
      }
      chunk->offsets.push_back(static_cast<uint16_t>(rows[b] - chunk_row));
      pick(values, values_at + b);
      ++b;
    } else {
      chunk->offsets.push_back(old->offsets[a]);
      pick(old->values, a);
      ++a;
    }
  }
  flush();
  SDB_ASSERT(chunk->values.size() == count);
  if (old && count != rows.size()) {
    chunk->stats = old->stats.Copy();
  }
  const duckdb::Vector added{values, values_at, values_at + rows.size()};
  chunk->stats.Merge(ChunkStatistics(type, added, rows.size()),
                     duckdb::StatsMergeType::EXPAND_BOUNDS);
  chunk->bytes = ChunkBytes(*chunk);
  return chunk;
}

bool OnlyIn(const ColumnPatch::Group& group, uint64_t slots) noexcept {
  for (size_t c = 0; c != ColumnPatch::kGroupChunks; ++c) {
    if (group.chunks[c] && ((slots >> c) & 1) == 0) {
      return false;
    }
  }
  return true;
}

template<typename Visit>
void ForEachRun(const ColumnPatch& patch, uint64_t first, uint64_t last,
                const Visit& visit) {
  const ColumnPatch::Chunk* chunk = nullptr;
  size_t index = 0;
  uint64_t row = 0;
  size_t length = 0;
  patch.ForEach(first, last,
                [&](uint64_t at, const ColumnPatch::Chunk& from, size_t i) {
                  const auto* in = &from;
                  if (length != 0 && in == chunk && i == index + length &&
                      at == row + length) {
                    ++length;
                    return;
                  }
                  if (length != 0) {
                    visit(*chunk, index, row, length);
                  }
                  chunk = in;
                  index = i;
                  row = at;
                  length = 1;
                });
  if (length != 0) {
    visit(*chunk, index, row, length);
  }
}

void CopyEntries(const ColumnPatch::Chunk& chunk, size_t index,
                 duckdb::Vector& out, duckdb::idx_t at, size_t length) {
  out.Copy(chunk.values, *duckdb::FlatVector::IncrementalSelectionVector(),
           chunk.values.size(), index, at, length);
}

struct DerivedRows {
  struct Row {
    duckdb::sel_t entry;
    duckdb::sel_t at;
  };

  void Add(const ColumnPatch::Chunk& from, size_t entry, duckdb::idx_t row) {
    if (&from != chunk) {
      Flush();
      chunk = &from;
    }
    rows.push_back({.entry = static_cast<duckdb::sel_t>(entry),
                    .at = static_cast<duckdb::sel_t>(row)});
  }

  void Flush() {
    if (rows.empty()) {
      return;
    }
    column.Derive(
      chunk->values, rows.size(),
      [&](duckdb::idx_t i) { return rows[i].entry; }, out,
      [&](duckdb::idx_t i) { return rows[i].at; });
    rows.clear();
  }

  const ScanColumn& column;
  duckdb::Vector& out;
  const ColumnPatch::Chunk* chunk = nullptr;
  std::vector<Row> rows;
};

void ApplyRange(const ColumnPatch& patch, const ScanColumn& column,
                uint64_t first, uint64_t count, duckdb::Vector& out,
                duckdb::idx_t at) {
  if (column.Derived()) {
    DerivedRows derived{.column = column, .out = out};
    patch.ForEach(first, first + count,
                  [&](uint64_t row, const ColumnPatch::Chunk& chunk, size_t i) {
                    derived.Add(chunk, i, at + (row - first));
                  });
    derived.Flush();
    return;
  }
  ForEachRun(patch, first, first + count,
             [&](const ColumnPatch::Chunk& chunk, size_t index, uint64_t row,
                 size_t length) {
               CopyEntries(chunk, index, out, at + (row - first), length);
             });
}

void Own(duckdb::Vector& vector, duckdb::idx_t count) {
  duckdb::Vector owned{vector.GetType(), count};
  owned.Copy(vector, *duckdb::FlatVector::IncrementalSelectionVector(), count,
             0, 0, count);
  duckdb::FlatVector::SetSize(owned, count);
  vector.Reference(owned);
}

std::vector<ColumnBlockMeta> PatchedBlocks(const ColumnReader& base,
                                           const ColumnPatch& patch) {
  const auto metas = base.DataBlocks();
  const bool covered = patch.Count() == base.RowCount();
  std::vector<ColumnBlockMeta> blocks;
  blocks.reserve(metas.size());
  for (size_t b = 0; b < metas.size(); ++b) {
    auto& block = blocks.emplace_back(ColumnBlockMeta{
      .statistics = covered ? duckdb::BaseStatistics::CreateEmpty(base.Type())
                            : metas[b].statistics.Copy(),
      .tuple_count = metas[b].tuple_count,
      .file_offset = metas[b].file_offset,
      .byte_size = metas[b].byte_size,
      .codec = metas[b].codec,
      .shared_offset = metas[b].shared_offset,
      .shared_size = metas[b].shared_size,
    });
    const auto first = base.DataBlockFirstRow(b);
    patch.MergeStats(first, first + metas[b].tuple_count, block.statistics);
  }
  return blocks;
}

std::vector<ColumnBlockMeta> NullBlocks(const duckdb::LogicalType& type,
                                        uint64_t rows) {
  const auto* codec = codecs::GetCodec(
    duckdb::CompressionType::COMPRESSION_UNCOMPRESSED, type.InternalType());
  SDB_ASSERT(codec);
  auto stats = duckdb::BaseStatistics::CreateEmpty(type);
  stats.SetHasNull();
  std::vector<ColumnBlockMeta> blocks;
  blocks.push_back(ColumnBlockMeta{
    .statistics = std::move(stats),
    .tuple_count = rows,
    .codec = codec,
  });
  return blocks;
}

class EveryRowValid final : public ColumnReader {
 public:
  explicit EveryRowValid(uint64_t rows) : EveryRowValid{OneBlock(rows)} {}

 private:
  explicit EveryRowValid(std::vector<ColumnBlockMeta> blocks)
    : ColumnReader{0, blocks.front().statistics.GetType(), blocks, nullptr, {}},
      _blocks{std::move(blocks)} {}

  static std::vector<ColumnBlockMeta> OneBlock(uint64_t rows) {
    const duckdb::LogicalType type{duckdb::LogicalTypeId::VALIDITY};
    auto stats = duckdb::BaseStatistics::CreateEmpty(type);
    stats.SetCounts(0, rows);
    std::vector<ColumnBlockMeta> blocks;
    blocks.push_back(ColumnBlockMeta{
      .statistics = std::move(stats),
      .tuple_count = rows,
      .codec = codecs::GetCodec(duckdb::CompressionType::COMPRESSION_EMPTY,
                                type.InternalType()),
    });
    return blocks;
  }

  std::vector<ColumnBlockMeta> _blocks;
};

}  // namespace

ColumnPatch::Chunk::Chunk(const duckdb::LogicalType& type,
                          duckdb::idx_t capacity)
  : values{type, capacity}, stats{duckdb::BaseStatistics::CreateEmpty(type)} {}

ColumnPatch::Group::Group(const duckdb::LogicalType& type)
  : stats{duckdb::BaseStatistics::CreateEmpty(type)} {}

ColumnPatch::ColumnPatch(duckdb::LogicalType type)
  : _type{std::move(type)},
    _stats{duckdb::BaseStatistics::CreateEmpty(_type)} {}

bool ColumnPatch::Patchable(const duckdb::LogicalType& type) noexcept {
  if (type.IsNested() || type.id() == duckdb::LogicalTypeId::VARIANT) {
    return false;
  }
  const auto physical = type.InternalType();
  return physical == duckdb::PhysicalType::VARCHAR ||
         duckdb::TypeIsConstantSize(physical);
}

std::shared_ptr<const ColumnPatch> ColumnPatch::Merge(
  const ColumnPatch* base, const duckdb::LogicalType& type,
  std::span<const uint64_t> rows, const duckdb::Vector& values) {
  SDB_ASSERT(rows.size() == values.size());
  auto next = std::make_shared<ColumnPatch>(type);
  if (base) {
    next->_groups = base->_groups;
    next->_count = base->_count;
    next->_bytes = base->_bytes;
  }
  for (size_t i = 0; i < rows.size();) {
    SDB_ASSERT(i == 0 || rows[i] > rows[i - 1]);
    const uint64_t group_id = rows[i] >> kGroupRowShift;
    auto it = absl::c_lower_bound(
      next->_groups, group_id,
      [](const auto& entry, uint64_t id) { return entry.first < id; });
    const bool existing = it != next->_groups.end() && it->first == group_id;
    auto group = std::make_shared<Group>(type);
    const Group* old_group = existing ? it->second.get() : nullptr;
    if (old_group) {
      group->chunks = old_group->chunks;
    }
    uint64_t touched = 0;
    bool overwritten = true;
    while (i < rows.size() && rows[i] >> kGroupRowShift == group_id) {
      const uint64_t chunk_id = rows[i] >> kChunkShift;
      size_t end = i + 1;
      while (end < rows.size() && rows[end] >> kChunkShift == chunk_id) {
        ++end;
      }
      const auto at = chunk_id & (kGroupChunks - 1);
      auto& slot = group->chunks[at];
      const auto* old = slot.get();
      auto merged = MergeChunk(type, old, chunk_id << kChunkShift,
                               rows.subspan(i, end - i), values, i);
      touched |= uint64_t{1} << at;
      overwritten = overwritten && merged->offsets.size() == end - i;
      next->_count =
        next->_count - (old ? old->offsets.size() : 0) + merged->offsets.size();
      next->_bytes = next->_bytes - (old ? old->bytes : 0) + merged->bytes;
      group->stats.Merge(merged->stats);
      slot = std::move(merged);
      i = end;
    }
    if (old_group && !(overwritten && OnlyIn(*old_group, touched))) {
      group->stats.Merge(old_group->stats);
    }
    next->_stats.Merge(group->stats);
    if (existing) {
      it->second = std::move(group);
    } else {
      next->_groups.emplace(it, group_id, std::move(group));
    }
  }
  if (base && next->_count != rows.size()) {
    next->_stats.Merge(base->_stats);
  }
  return next;
}

std::shared_ptr<const ColumnPatch> ColumnPatch::Merge(const ColumnPatch* base,
                                                      const ColumnPatch& added,
                                                      Parallel parallel) {
  auto next = std::make_shared<ColumnPatch>(added._type);
  if (base) {
    next->_groups = base->_groups;
    next->_count = base->_count;
    next->_bytes = base->_bytes;
  }
  struct Touched {
    size_t at = 0;
    bool existing = false;
    std::shared_ptr<const Group> group;
    int64_t count = 0;
    int64_t bytes = 0;
  };
  std::vector<Touched> touched(added._groups.size());
  for (size_t g = 0, at = 0; g != added._groups.size(); ++g) {
    const auto group_id = added._groups[g].first;
    while (at != next->_groups.size() && next->_groups[at].first < group_id) {
      ++at;
    }
    touched[g].at = at;
    touched[g].existing =
      at != next->_groups.size() && next->_groups[at].first == group_id;
  }
  parallel(touched.size(), [&](size_t g) {
    const auto& [group_id, from] = added._groups[g];
    auto& entry = touched[g];
    const auto* old =
      entry.existing ? next->_groups[entry.at].second.get() : nullptr;
    if (!old) {
      for (const auto& chunk : from->chunks) {
        if (chunk) {
          entry.count += static_cast<int64_t>(chunk->offsets.size());
          entry.bytes += static_cast<int64_t>(chunk->bytes);
        }
      }
      entry.group = from;
      return;
    }
    auto group = std::make_shared<Group>(added._type);
    group->chunks = old->chunks;
    bool overwritten = true;
    std::vector<uint64_t> rows;
    for (size_t c = 0; c != kGroupChunks; ++c) {
      const auto& chunk = from->chunks[c];
      if (!chunk) {
        overwritten = overwritten && !old->chunks[c];
        continue;
      }
      auto& slot = group->chunks[c];
      const auto* prev = slot.get();
      auto merged = chunk;
      if (prev) {
        const uint64_t chunk_row =
          (group_id << kGroupRowShift) + (uint64_t{c} << kChunkShift);
        rows.clear();
        irs::containers::ReserveMore(rows, chunk->offsets.size());
        for (const auto offset : chunk->offsets) {
          rows.push_back(chunk_row + offset);
        }
        merged =
          MergeChunk(added._type, prev, chunk_row, rows, chunk->values, 0);
      }
      overwritten =
        overwritten && merged->offsets.size() == chunk->offsets.size();
      entry.count += static_cast<int64_t>(merged->offsets.size()) -
                     static_cast<int64_t>(prev ? prev->offsets.size() : 0);
      entry.bytes += static_cast<int64_t>(merged->bytes) -
                     static_cast<int64_t>(prev ? prev->bytes : 0);
      group->stats.Merge(merged->stats);
      slot = std::move(merged);
    }
    if (!overwritten) {
      group->stats.Merge(old->stats);
    }
    entry.group = std::move(group);
  });
  decltype(next->_groups) groups;
  groups.reserve(next->_groups.size() + touched.size());
  size_t kept = 0;
  for (size_t g = 0; g != touched.size(); ++g) {
    auto& entry = touched[g];
    for (; kept != entry.at; ++kept) {
      groups.push_back(std::move(next->_groups[kept]));
    }
    if (entry.existing) {
      ++kept;
    }
    next->_count += static_cast<uint64_t>(entry.count);
    next->_bytes += static_cast<uint64_t>(entry.bytes);
    next->_stats.Merge(entry.group->stats);
    groups.emplace_back(added._groups[g].first, std::move(entry.group));
  }
  for (; kept != next->_groups.size(); ++kept) {
    groups.push_back(std::move(next->_groups[kept]));
  }
  next->_groups = std::move(groups);
  if (base && next->_count != added._count) {
    next->_stats.Merge(base->_stats);
  }
  return next;
}

ColumnPatch::Entries ColumnPatch::EntriesSince(const ColumnPatch* since) const {
  const auto changed = [&](auto&& visit) {
    auto old = since ? since->_groups.begin() : _groups.end();
    const auto old_end = since ? since->_groups.end() : _groups.end();
    for (const auto& [group_id, group] : _groups) {
      while (old != old_end && old->first < group_id) {
        ++old;
      }
      const Group* before =
        old != old_end && old->first == group_id ? old->second.get() : nullptr;
      if (before == group.get()) {
        continue;
      }
      for (size_t c = 0; c < kGroupChunks; ++c) {
        const auto& chunk = group->chunks[c];
        if (chunk && (!before || before->chunks[c] != chunk)) {
          visit((group_id << kGroupRowShift) + (uint64_t{c} << kChunkShift),
                *chunk);
        }
      }
    }
  };
  size_t count = 0;
  changed([&](uint64_t, const Chunk& chunk) { count += chunk.offsets.size(); });
  Entries entries{.values = duckdb::Vector{_type, count}};
  entries.rows.reserve(count);
  changed([&](uint64_t chunk_row, const Chunk& chunk) {
    for (const auto offset : chunk.offsets) {
      entries.rows.push_back(chunk_row + offset);
    }
    entries.values.Append(chunk.values, chunk.values.size());
  });
  return entries;
}

const ColumnPatch::Chunk* ColumnPatch::FindChunk(
  uint64_t chunk) const noexcept {
  const uint64_t group_id = chunk >> kGroupShift;
  const auto it = absl::c_lower_bound(
    _groups, group_id,
    [](const auto& entry, uint64_t id) { return entry.first < id; });
  if (it == _groups.end() || it->first != group_id) {
    return nullptr;
  }
  return it->second->chunks[chunk & (kGroupChunks - 1)].get();
}

bool ColumnPatch::SameRows(const ColumnPatch& other) const noexcept {
  if (_count != other._count || _groups.size() != other._groups.size()) {
    return false;
  }
  for (size_t g = 0; g != _groups.size(); ++g) {
    const auto& [id, group] = _groups[g];
    const auto& [other_id, other_group] = other._groups[g];
    if (id != other_id) {
      return false;
    }
    for (size_t c = 0; c != kGroupChunks; ++c) {
      const auto* lhs = group->chunks[c].get();
      const auto* rhs = other_group->chunks[c].get();
      if (lhs != rhs && (!lhs || !rhs || lhs->offsets != rhs->offsets)) {
        return false;
      }
    }
  }
  return true;
}

void ColumnPatch::AddRows(DocumentMaskBuilder& docs) const {
  std::vector<doc_id_t> rows;
  ForEachChunk([&](uint64_t first, const Chunk& chunk) {
    irs::containers::ReserveMore(rows, chunk.offsets.size());
    for (const auto offset : chunk.offsets) {
      const doc_id_t doc = first + offset;
      if (!rows.empty() && doc >> 16 != rows.back() >> 16) {
        docs.AddSorted(rows);
        rows.clear();
      }
      rows.push_back(doc);
    }
  });
  docs.AddSorted(rows);
}

ColumnPatch::Builder::Builder(duckdb::LogicalType type)
  : _type{std::move(type)} {}

ColumnPatch::Builder::Building& ColumnPatch::Builder::GroupOf(uint64_t id) {
  if (!_groups.empty() && _groups.back().id == id) {
    return _groups.back();
  }
  auto it = absl::c_lower_bound(
    _groups, id,
    [](const Building& group, uint64_t key) { return group.id < key; });
  if (it == _groups.end() || it->id != id) {
    it = _groups.insert(it, Building{.id = id});
  }
  return *it;
}

void ColumnPatch::Builder::Add(std::span<const uint64_t> rows,
                               const duckdb::Vector& values) {
  SDB_ASSERT(rows.size() == values.size());
  for (size_t i = 0; i < rows.size();) {
    const uint64_t chunk_id = rows[i] >> kChunkShift;
    size_t end = i + 1;
    while (end < rows.size() && rows[end] >> kChunkShift == chunk_id) {
      ++end;
    }
    const uint64_t chunk_row = chunk_id << kChunkShift;
    const auto taken = rows.subspan(i, end - i);
    auto& slot =
      GroupOf(rows[i] >> kGroupRowShift).chunks[chunk_id & (kGroupChunks - 1)];
    if (slot && chunk_row + slot->offsets.back() < taken.front()) {
      irs::containers::ReserveMore(slot->offsets, taken.size());
      for (const auto row : taken) {
        slot->offsets.push_back(static_cast<uint16_t>(row - chunk_row));
      }
      const duckdb::Vector added{values, i, end};
      slot->values.Append(added, taken.size(),
                          duckdb::VectorAppendMode::ALLOW_RESIZE);
      slot->stats.Merge(ChunkStatistics(_type, added, taken.size()));
    } else {
      slot = MergeChunk(_type, slot.get(), chunk_row, taken, values, i);
    }
    i = end;
  }
}

std::shared_ptr<const ColumnPatch> ColumnPatch::Builder::Finish() && {
  auto patch = std::make_shared<ColumnPatch>(_type);
  patch->_groups.reserve(_groups.size());
  for (auto& building : _groups) {
    auto group = std::make_shared<Group>(_type);
    for (size_t c = 0; c != kGroupChunks; ++c) {
      auto& chunk = building.chunks[c];
      if (!chunk) {
        continue;
      }
      chunk->bytes = ChunkBytes(*chunk);
      patch->_count += chunk->offsets.size();
      patch->_bytes += chunk->bytes;
      group->stats.Merge(chunk->stats);
      group->chunks[c] = std::move(chunk);
    }
    patch->_stats.Merge(group->stats);
    patch->_groups.emplace_back(building.id, std::move(group));
  }
  _groups.clear();
  return patch;
}

bool ColumnPatch::Overlaps(uint64_t first, uint64_t last) const noexcept {
  if (first >= last || _groups.empty()) {
    return false;
  }
  for (uint64_t c = first >> kChunkShift; c <= (last - 1) >> kChunkShift; ++c) {
    const auto* chunk = FindChunk(c);
    if (!chunk) {
      continue;
    }
    const uint64_t chunk_row = c << kChunkShift;
    const auto from =
      static_cast<uint16_t>(first > chunk_row ? first - chunk_row : 0);
    const auto it = absl::c_lower_bound(chunk->offsets, from);
    if (it != chunk->offsets.end() && chunk_row + *it < last) {
      return true;
    }
  }
  return false;
}

void ColumnPatch::MergeStats(uint64_t first, uint64_t last,
                             duckdb::BaseStatistics& stats) const {
  if (first >= last) {
    return;
  }
  auto it = absl::c_lower_bound(
    _groups, first >> kGroupRowShift,
    [](const auto& entry, uint64_t id) { return entry.first < id; });
  for (; it != _groups.end(); ++it) {
    const uint64_t group_row = it->first << kGroupRowShift;
    if (group_row >= last) {
      return;
    }
    if (group_row >= first &&
        group_row + (uint64_t{1} << kGroupRowShift) <= last) {
      stats.Merge(it->second->stats, duckdb::StatsMergeType::EXPAND_BOUNDS);
      continue;
    }
    for (size_t c = 0; c < kGroupChunks; ++c) {
      const auto& chunk = it->second->chunks[c];
      const uint64_t chunk_row = group_row + (uint64_t{c} << kChunkShift);
      if (chunk && chunk_row < last && chunk_row + kChunkRows > first) {
        stats.Merge(chunk->stats, duckdb::StatsMergeType::EXPAND_BOUNDS);
      }
    }
  }
}

NullColumnReader::NullColumnReader(field_id id, const duckdb::LogicalType& type,
                                   uint64_t rows)
  : NullColumnReader{id, type, NullBlocks(type, rows)} {}

NullColumnReader::NullColumnReader(field_id id, const duckdb::LogicalType& type,
                                   std::vector<ColumnBlockMeta> blocks)
  : ColumnReader{id, type, blocks, nullptr, {}}, _blocks{std::move(blocks)} {
  _in_memory = true;
}

duckdb::idx_t NullColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                     duckdb::idx_t count) const {
  duckdb::ConstantVector::SetNull(result, duckdb::count_t{count});
  s.st.offset_in_column += count;
  return count;
}

duckdb::idx_t NullColumnReader::ScanCount(ScanState& s, duckdb::Vector& result,
                                          duckdb::idx_t count,
                                          duckdb::idx_t result_offset) const {
  auto& validity = duckdb::FlatVector::ValidityMutable(result);
  for (duckdb::idx_t i = 0; i < count; ++i) {
    validity.SetInvalid(result_offset + i);
  }
  if (result.size() < result_offset + count) {
    duckdb::FlatVector::SetSize(result, result_offset + count);
  }
  s.st.offset_in_column += count;
  return count;
}

duckdb::idx_t NullColumnReader::GatherFilter(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  const duckdb::TableFilter&, duckdb::TableFilterState& filter_state,
  NullCheckKind, duckdb::Vector& scratch) const {
  SDB_ASSERT(anchor >= s.st.offset_in_column,
             "GatherFilter requires ascending rows");
  s.st.offset_in_column = anchor + span;
  duckdb::ConstantVector::SetNull(scratch, duckdb::count_t{span});
  return codecs::FilterRows(sel, scratch, filter_state, span, sel_count);
}

bool NullColumnReader::FetchPoint(PointReader&, uint64_t, duckdb::Vector& out,
                                  duckdb::idx_t out_offset) const {
  duckdb::FlatVector::SetNull(out, out_offset, true);
  return false;
}

PatchedColumnReader::PatchedColumnReader(
  std::unique_ptr<const ColumnReader> base,
  std::shared_ptr<const ColumnPatch> patch)
  : PatchedColumnReader{*base, std::move(patch)} {
  _owned = std::move(base);
}

PatchedColumnReader::PatchedColumnReader(
  const ColumnReader& base, std::shared_ptr<const ColumnPatch> patch)
  : PatchedColumnReader{base, PatchedBlocks(base, *patch), std::move(patch)} {}

PatchedColumnReader::PatchedColumnReader(
  const ColumnReader& base, std::vector<ColumnBlockMeta> blocks,
  std::shared_ptr<const ColumnPatch> patch)
  : ColumnReader{base.Id(), base.Type(), blocks, nullptr, {}},
    _blocks{std::move(blocks)},
    _patch{std::move(patch)} {
  _patch_base = &base;
  _validity_view = base.Validity();
  _row_count = base.RowCount();
  if (_patch->Count() == _row_count) {
    _stats = _patch->Stats().ToUnique();
  } else {
    auto stats = base.MergedStatistics().Copy();
    stats.Merge(_patch->Stats(), duckdb::StatsMergeType::EXPAND_BOUNDS);
    _stats = stats.ToUnique();
  }
  _distinct = base.Distinct();
  _array_size = base.ArraySize();
  _cache_id = base.CacheId();
  _in_memory = base.InMemory();
}

duckdb::idx_t PatchedColumnReader::Scan(ScanState& s, duckdb::Vector& result,
                                        duckdb::idx_t count) const {
  const auto first = _patch_base->GatherCursor(s);
  if (result.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
      _patch->Overlaps(first, first + count)) {
    ResetOutput(*_patch_base, s);
    const auto n = _patch_base->ScanCount(s, result, count, 0);
    if (n != 0) {
      ApplyRange(*_patch, s.column, first, n, result, 0);
    }
    return n;
  }
  const auto n = _patch_base->Scan(s, result, count);
  if (n != 0 && _patch->Overlaps(first, first + n)) {
    Own(result, n);
    ApplyRange(*_patch, s.column, first, n, result, 0);
  }
  return n;
}

duckdb::idx_t PatchedColumnReader::ScanCount(
  ScanState& s, duckdb::Vector& result, duckdb::idx_t count,
  duckdb::idx_t result_offset) const {
  const auto first = _patch_base->GatherCursor(s);
  const auto n = _patch_base->ScanCount(s, result, count, result_offset);
  if (n != 0 && _patch->Overlaps(first, first + n)) {
    ApplyRange(*_patch, s.column, first, n, result, result_offset);
  }
  return n;
}

void PatchedColumnReader::ApplySelected(const ScanColumn& column,
                                        uint64_t anchor,
                                        const duckdb::SelectionVector& sel,
                                        duckdb::idx_t hits, duckdb::Vector& out,
                                        duckdb::idx_t at) const {
  DerivedRows derived{.column = column, .out = out};
  duckdb::idx_t i = 0;
  ForEachRun(*_patch, anchor + sel.get_index(0),
             anchor + sel.get_index(hits - 1) + 1,
             [&](const ColumnPatch::Chunk& chunk, size_t index, uint64_t row,
                 size_t length) {
               for (size_t k = 0; k < length; ++k) {
                 const uint64_t target = row + k;
                 while (i < hits && anchor + sel.get_index(i) < target) {
                   ++i;
                 }
                 if (i == hits) {
                   return;
                 }
                 if (anchor + sel.get_index(i) != target) {
                   continue;
                 }
                 if (column.Derived()) {
                   derived.Add(chunk, index + k, at + i);
                 } else {
                   CopyEntries(chunk, index + k, out, at + i, 1);
                 }
               }
             });
  derived.Flush();
}

void PatchedColumnReader::GatherScatter(ScanState& s, uint64_t anchor,
                                        const duckdb::SelectionVector& sel,
                                        duckdb::idx_t hits, duckdb::Vector& out,
                                        duckdb::idx_t at) const {
  _patch_base->GatherScatter(s, anchor, sel, hits, out, at);
  if (hits != 0 && _patch->Overlaps(anchor + sel.get_index(0),
                                    anchor + sel.get_index(hits - 1) + 1)) {
    ApplySelected(s.column, anchor, sel, hits, out, at);
  }
}

void PatchedColumnReader::GatherDense(ScanState& s, uint64_t anchor,
                                      const duckdb::SelectionVector& sel,
                                      duckdb::idx_t hits, duckdb::idx_t span,
                                      duckdb::Vector& out) const {
  _patch_base->GatherDense(s, anchor, sel, hits, span, out);
  if (hits != 0 && _patch->Overlaps(anchor + sel.get_index(0),
                                    anchor + sel.get_index(hits - 1) + 1)) {
    Own(out, hits);
    ApplySelected(s.column, anchor, sel, hits, out, 0);
  }
}

duckdb::idx_t PatchedColumnReader::GatherFilter(
  ScanState& s, uint64_t anchor, duckdb::idx_t span,
  duckdb::SelectionVector& sel, duckdb::idx_t sel_count,
  const duckdb::TableFilter& filter, duckdb::TableFilterState& filter_state,
  NullCheckKind null_check, duckdb::Vector& scratch) const {
  if (!_patch->Overlaps(anchor, anchor + span)) {
    return _patch_base->GatherFilter(s, anchor, span, sel, sel_count, filter,
                                     filter_state, null_check, scratch);
  }
  const auto cur = _patch_base->GatherCursor(s);
  SDB_ASSERT(anchor >= cur, "GatherFilter requires ascending rows");
  _patch_base->Skip(s, anchor - cur);
  scratch.Reference(duckdb::Vector{scratch.GetType(), span});
  _patch_base->ScanCount(s, scratch, span, 0);
  if (scratch.size() < span) {
    duckdb::FlatVector::SetSize(scratch, span);
  }
  ApplyRange(*_patch, s.column, anchor, span, scratch, 0);
  return codecs::FilterRows(sel, scratch, filter_state, span, sel_count);
}

bool PatchedColumnReader::FetchPoint(PointReader& reader, uint64_t row,
                                     duckdb::Vector& out,
                                     duckdb::idx_t out_offset) const {
  if (const auto* chunk = _patch->FindChunk(row >> ColumnPatch::kChunkShift)) {
    const auto offset =
      static_cast<uint16_t>(row & (ColumnPatch::kChunkRows - 1));
    const auto it = absl::c_lower_bound(chunk->offsets, offset);
    if (it != chunk->offsets.end() && *it == offset) {
      const auto index =
        static_cast<size_t>(std::distance(chunk->offsets.begin(), it));
      if (const auto& column = reader.Column(); column.Derived()) {
        column.Derive(
          chunk->values, 1, [&](duckdb::idx_t) { return index; }, out,
          [&](duckdb::idx_t) { return out_offset; });
      } else {
        CopyEntries(*chunk, index, out, out_offset, 1);
      }
      return duckdb::FlatVector::Validity(chunk->values).RowIsValid(index);
    }
  }
  return _patch_base->FetchPoint(reader, row, out, out_offset);
}

bool PatchedColumnReader::ValidPoint(PointReader& reader, uint64_t row,
                                     duckdb::Vector& scratch) const {
  if (const auto* chunk = _patch->FindChunk(row >> ColumnPatch::kChunkShift)) {
    const auto offset =
      static_cast<uint16_t>(row & (ColumnPatch::kChunkRows - 1));
    const auto it = absl::c_lower_bound(chunk->offsets, offset);
    if (it != chunk->offsets.end() && *it == offset) {
      return duckdb::FlatVector::Validity(chunk->values)
        .RowIsValid(
          static_cast<size_t>(std::distance(chunk->offsets.begin(), it)));
    }
  }
  return _patch_base->ValidPoint(reader, row, scratch);
}

const ColumnReader& ReaderOf(const ColumnReader& column,
                             const ScanColumn& output,
                             std::unique_ptr<const ColumnReader>& owned) {
  const auto& stored = column.Patched() ? *column.PatchBase() : column;
  if (output.Output() != ColumnOutput::NonZeroLength || stored.InMemory() ||
      absl::c_any_of(stored.DataBlocks(), [](const ColumnBlockMeta& block) {
        return block.codec->decompression.KeepsNulls() &&
               block.statistics.CanHaveNull();
      })) {
    return column;
  }
  const auto* validity = stored.Validity();
  if (!validity) {
    owned = std::make_unique<EveryRowValid>(stored.RowCount());
    validity = owned.get();
  }
  if (!column.Patched()) {
    return *validity;
  }
  const auto& patch = utils::downCast<PatchedColumnReader>(column).Patch();
  owned = owned ? std::make_unique<PatchedColumnReader>(std::move(owned), patch)
                : std::make_unique<PatchedColumnReader>(*validity, patch);
  return *owned;
}

}  // namespace irs
