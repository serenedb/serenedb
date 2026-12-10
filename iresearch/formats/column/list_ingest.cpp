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

#include "iresearch/formats/column/list_ingest.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <iresearch/common/types/selection_vector.hpp>
#include <iresearch/common/types/vector_cache.hpp>
#include <iresearch/common/vector/array_vector.hpp>
#include <iresearch/common/vector/dictionary_vector.hpp>
#include <iresearch/common/vector/immutable_strings.hpp>
#include <iresearch/common/vector/list_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <ranges>
#include <utility>

#include "iresearch/formats/column/list_ingest.tpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/tracked.hpp"

namespace irs {

WriteChunk RefChunk(const duckdb::Vector& vec, duckdb::idx_t count) {
  auto ref = duckdb::Vector::Ref(vec);
  duckdb::FlatVector::SetSize(ref, count);
  return {std::move(ref), count};
}

void SliceChunks(TrackedVector<WriteChunk>& out, const duckdb::Vector& vec,
                 duckdb::idx_t base, duckdb::idx_t count) {
  duckdb::idx_t off = 0;
  while (off < count) {
    const auto take =
      std::min<duckdb::idx_t>(count - off, STANDARD_VECTOR_SIZE);
    if (base == 0 && take == vec.size()) {
      out.push_back(RefChunk(vec, take));
    } else {
      duckdb::Vector view{vec, base + off, base + off + take};
      out.push_back(WriteChunk{std::move(view), take});
    }
    off += take;
  }
}

void ListKeys::Node::Assign(TrackedAllocator<> alloc,
                            const duckdb::Vector& vec) {
  vec.ToUnifiedFormat(format);
  flat = !format.sel->IsSet();
  all_valid = format.validity.CannotHaveNull();
  const auto& type = vec.GetType();
  switch (type.InternalType()) {
    case duckdb::PhysicalType::STRUCT: {
      kind = Kind::Struct;
      const auto& fields = duckdb::StructVector::GetEntries(vec);
      Resize(alloc, fields.size());
      for (size_t c = 0; c < fields.size(); ++c) {
        children[c].Assign(alloc, fields[c]);
      }
    } break;
    case duckdb::PhysicalType::LIST:
      kind = Kind::List;
      Resize(alloc, 1);
      children[0].Assign(alloc, duckdb::ListVector::GetChild(vec));
      break;
    case duckdb::PhysicalType::ARRAY:
      kind = Kind::Array;
      width = duckdb::ArrayType::GetSize(type);
      Resize(alloc, 1);
      children[0].Assign(alloc, duckdb::ArrayVector::GetChild(vec));
      break;
    case duckdb::PhysicalType::VARCHAR:
      kind = Kind::String;
      width = sizeof(duckdb::string_t);
      break;
    default:
      kind = Kind::Fixed;
      width = duckdb::GetTypeIdSize(type.InternalType());
      SDB_ASSERT(width <= kMaxHashedWidth);
      break;
  }
}

void ListKeys::Node::Resize(TrackedAllocator<> alloc, size_t count) {
  for (size_t c = count; c < children.size(); ++c) {
    children[c].Free(alloc);
  }
  children.Resize(alloc, count);
}

void ListKeys::Node::Free(TrackedAllocator<> alloc) noexcept {
  for (auto& child : children) {
    child.Free(alloc);
  }
  children.Free(alloc);
}

void ListKeys::Clear() noexcept {
  for (auto& chunk : _chunks) {
    chunk.Free(_alloc);
    chunk.format = duckdb::UnifiedVectorFormat{};
  }
}

ListIngest::ListIngest(TrackedAllocator<> alloc,
                       const duckdb::LogicalType& type, bool borrow,
                       uint64_t code_base, uint64_t running)
  : _child_type{duckdb::ListType::GetChildType(type)},
    _borrow{borrow},
    _buffers{DuckAllocator(alloc)},
    _codes{alloc},
    _ends{alloc},
    _elems{alloc},
    _keys{alloc},
    _heads{alloc},
    _reps{alloc},
    _fresh{alloc},
    _picked{alloc},
    _source{alloc},
    _source_codes{alloc} {
  Reset(code_base, running);
}

void ListIngest::AddNulls(duckdb::idx_t count) {
  for (duckdb::idx_t i = 0; i < count; ++i) {
    PushNull();
  }
}

void ListIngest::Add(const duckdb::Vector& vec, duckdb::idx_t off,
                     duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat parent;
  vec.ToUnifiedFormat(parent);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(parent);
  const auto& child = duckdb::ListVector::GetChild(vec);
  if (!_dedup) {
    if (++_off_chunks % kProbeEvery != 0 ||
        !Repetitive(parent, entries, child, off, count)) {
      AddDistinct(parent, entries, child, off, count);
      return;
    }
    _dedup = true;
    OpenWindow();
  } else {
    _keys.SetChunk(ListKeys::kSource, child);
  }
  _fresh.clear();
  _picked.clear();
  AddRows(parent, entries, TrackSource(vec), off, count);
  Store(child);
}

void ListIngest::CheckDistinct() {
  if (_dedup && _window_lists * 10 > _window_rows * 9) {
    _dedup = false;
    _off_chunks = 0;
    _sequence = true;
    Forget();
    if (_borrow) {
      FlushTail();
    }
  }
}

ListParts ListIngest::Take() {
  auto codes =
    std::exchange(_codes, TrackedVector<uint64_t>{_codes.get_allocator()});
  auto ends =
    std::exchange(_ends, TrackedVector<uint64_t>{_ends.get_allocator()});
  FlushTail();
  ListParts out{
    .codes = std::move(codes),
    .ends = std::move(ends),
    .elems = std::move(_elems),
    .elem_count = _running - _elem_base,
    .distinct = _next_code - _code_base,
    .next_code = _next_code,
    .running = _running,
  };
  _elems.clear();
  Forget();
  Reset(_next_code, _running);
  return out;
}

void ListIngest::Reset(uint64_t code_base, uint64_t running) {
  _code_base = code_base;
  _next_code = code_base;
  _last_code = code_base;
  _running = running;
  _elem_base = running;
  _sequence = true;
  _dedup = true;
  _prev = kNoRep;
  _off_chunks = 0;
  OpenWindow();
}

duckdb::Vector& ListIngest::Tail() {
  if (!_tail) {
    _tail.emplace(
      duckdb::VectorCache{_buffers, duckdb::LogicalType::LIST(_child_type), 1});
  }
  return *_tail;
}

void ListIngest::FlushTail() {
  if (!_tail) {
    return;
  }
  SliceChunks(_elems, duckdb::ListVector::GetChildMutable(*_tail), 0,
              duckdb::ListVector::GetListSize(*_tail));
  _tail.reset();
}

void ListIngest::AddRows(const duckdb::UnifiedVectorFormat& parent,
                         const duckdb::list_entry_t* entries, bool cached,
                         duckdb::idx_t off, duckdb::idx_t count) {
  for (duckdb::idx_t i = off; i < off + count; ++i) {
    const auto idx = parent.sel->get_index(i);
    if (!parent.validity.RowIsValid(idx)) {
      PushNull();
      continue;
    }
    ++_window_rows;
    if (cached && idx < _source_codes.size() && _source_codes[idx] != 0) {
      _last_code = _source_codes[idx] - 1;
      PushCode(_last_code);
      _sequence = false;
      continue;
    }
    const auto& entry = entries[idx];
    uint32_t rep = kNoRep;
    const auto found = FindDirect(entry, rep);
    _last_code = found != kNoCode ? found : _next_code++;
    if (cached) {
      if (idx >= _source_codes.size()) {
        _source_codes.resize(idx + 1, 0);
      }
      _source_codes[idx] = _last_code + 1;
    }
    PushCode(_last_code);
    if (found != kNoCode) {
      _sequence = false;
      continue;
    }
    ++_window_lists;
    const auto first = static_cast<duckdb::sel_t>(entry.offset);
    _fresh.push_back(Fresh{rep, _picked.size()});
    _picked.append_range(std::views::iota(
      first, first + static_cast<duckdb::sel_t>(entry.length)));
    _running += entry.length;
    _ends.push_back(_running);
  }
}

bool ListIngest::Repetitive(const duckdb::UnifiedVectorFormat& parent,
                            const duckdb::list_entry_t* entries,
                            const duckdb::Vector& child, duckdb::idx_t off,
                            duckdb::idx_t count) {
  _keys.SetChunk(ListKeys::kSource, child);
  std::array<uint64_t, kProbeRows> probe;
  size_t sampled = 0;
  const auto end = off + std::min(count, kProbeRows);
  for (duckdb::idx_t i = off; i < end; ++i) {
    const auto idx = parent.sel->get_index(i);
    if (!parent.validity.RowIsValid(idx)) {
      continue;
    }
    const auto& entry = entries[idx];
    probe[sampled++] = _keys.Hash(entry.offset, entry.length);
  }
  if (sampled == 0) {
    return false;
  }
  const std::span<uint64_t> hashes{probe.data(), sampled};
  absl::c_sort(hashes);
  const auto distinct =
    static_cast<size_t>(std::ranges::unique(hashes).begin() - hashes.begin());
  return distinct * 2 <= sampled;
}

void ListIngest::AddDistinct(const duckdb::UnifiedVectorFormat& parent,
                             const duckdb::list_entry_t* entries,
                             const duckdb::Vector& child, duckdb::idx_t off,
                             duckdb::idx_t count) {
  uint64_t run_begin = 0;
  uint64_t run_end = 0;
  for (duckdb::idx_t i = off; i < off + count; ++i) {
    const auto idx = parent.sel->get_index(i);
    if (!parent.validity.RowIsValid(idx)) {
      PushNull();
      continue;
    }
    ++_window_rows;
    ++_window_lists;
    const auto& entry = entries[idx];
    if (entry.offset != run_end) {
      AppendRange(child, run_begin, run_end - run_begin);
      run_begin = entry.offset;
    }
    run_end = entry.offset + entry.length;
    _last_code = _next_code++;
    _running += entry.length;
    _ends.push_back(_running);
    PushCode(_last_code);
  }
  AppendRange(child, run_begin, run_end - run_begin);
}

void ListIngest::AppendRange(const duckdb::Vector& child, uint64_t begin,
                             uint64_t length) {
  if (length == 0) {
    return;
  }
  if (_borrow) {
    SliceChunks(_elems, child, begin, length);
    return;
  }
  const duckdb::Vector range{child, static_cast<duckdb::idx_t>(begin),
                             static_cast<duckdb::idx_t>(begin + length)};
  duckdb::ImmutableStrings::Append(Tail(), range,
                                   static_cast<duckdb::idx_t>(length));
}

bool ListIngest::TrackSource(const duckdb::Vector& vec) {
  if (vec.GetVectorType() != duckdb::VectorType::DICTIONARY_VECTOR) {
    return false;
  }
  const auto& id = duckdb::DictionaryVector::DictionaryId(vec);
  if (id.empty() || std::string_view{id} !=
                      std::string_view{_source.data(), _source.size()}) {
    _source.assign(id.begin(), id.end());
    _source_codes.clear();
  }
  return true;
}

void ListIngest::Forget() {
  _source.clear();
  _source_codes.clear();
  _prev = kNoRep;
  _heads.clear();
  _reps.clear();
  _keys.Clear();
}

void ListIngest::Store(const duckdb::Vector& child) {
  if (_picked.empty()) {
    return;
  }
  auto& tail = Tail();
  const auto base = duckdb::ListVector::GetListSize(tail);
  const auto count = static_cast<duckdb::idx_t>(_picked.size());
  const duckdb::Vector picked{
    child, duckdb::SelectionVector{_picked.data(), count}, count};
  duckdb::ImmutableStrings::Append(tail, picked, count);
  for (const auto& fresh : _fresh) {
    if (fresh.rep == kNoRep) {
      continue;
    }
    auto& rep = _reps[fresh.rep];
    rep.offset = base + fresh.picked;
    rep.chunk = ListKeys::kStore;
  }
  _keys.SetChunk(ListKeys::kStore, duckdb::ListVector::GetChild(tail));
}

}  // namespace irs
