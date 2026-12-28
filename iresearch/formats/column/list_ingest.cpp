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
#include <array>
#include <ranges>
#include <span>
#include <utility>

#include "iresearch/formats/column/list_ingest_impl.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/struct.hpp"

namespace irs {

WriteChunk RefChunk(const duckdb::Vector& vec, duckdb::idx_t count) {
  auto ref = duckdb::Vector::Ref(vec);
  duckdb::FlatVector::SetSize(ref, count);
  return {std::move(ref), count};
}

void SliceChunks(std::vector<WriteChunk>& out, const duckdb::Vector& vec,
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

void ListKeys::Node::Assign(const duckdb::Vector& vec) {
  vec.ToUnifiedFormat(format);
  flat = !format.sel->IsSet();
  all_valid = format.validity.CannotHaveNull();
  const auto& type = vec.GetType();
  switch (type.InternalType()) {
    case duckdb::PhysicalType::STRUCT: {
      kind = Kind::Struct;
      const auto& fields = duckdb::StructVector::GetEntries(vec);
      children.resize(fields.size());
      for (size_t c = 0; c < fields.size(); ++c) {
        children[c].Assign(fields[c]);
      }
    } break;
    case duckdb::PhysicalType::LIST:
      kind = Kind::List;
      children.resize(1);
      children[0].Assign(duckdb::ListVector::GetChild(vec));
      break;
    case duckdb::PhysicalType::ARRAY:
      kind = Kind::Array;
      width = duckdb::ArrayType::GetSize(type);
      children.resize(1);
      children[0].Assign(duckdb::ArrayVector::GetChild(vec));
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

ListIngest::ListIngest(const duckdb::LogicalType& type, bool borrow,
                       uint64_t code_base, uint64_t running)
  : _child_type{duckdb::ListType::GetChildType(type)}, _borrow{borrow} {
  Reset(code_base, running);
}

void ListIngest::AddNulls(duckdb::idx_t count) {
  for (duckdb::idx_t i = 0; i < count; ++i) {
    _codes.push_back(NullCode());
  }
}

void ListIngest::Add(const duckdb::Vector& vec, duckdb::idx_t off,
                     duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat parent;
  vec.ToUnifiedFormat(parent);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(parent);
  const auto& child = duckdb::ListVector::GetChild(vec);
  if (_dedup) {
    _keys.SetChunk(ListKeys::kSource, child);
  } else if (Repetitive(parent, entries, child, off, count)) {
    _dedup = true;
    OpenWindow();
  } else {
    AddDistinct(parent, entries, child, off, count);
    return;
  }
  _fresh.clear();
  _picked.clear();
  AddRows(parent, entries, TrackSource(vec), off, count);
  Store(child);
  if (_window_rows >= kProbeLists && _window_lists * 10 > _window_rows * 9) {
    _dedup = false;
    _sequence = true;
    Forget();
    if (_borrow) {
      FlushTail();
    }
  }
}

ListParts ListIngest::Take() {
  ListParts out;
  out.codes = std::exchange(_codes, {});
  out.ends = std::exchange(_ends, {});
  FlushTail();
  out.elems = std::move(_elems);
  out.elem_count = _running - _elem_base;
  out.distinct = _next_code - _code_base;
  out.next_code = _next_code;
  out.running = _running;
  _elems.clear();
  Forget();
  Reset(_next_code, _running);
  return out;
}

uint64_t ListIngest::Bytes() const noexcept {
  uint64_t bytes =
    (_codes.capacity() + _ends.capacity() + _source_codes.capacity() +
     _probe.capacity()) *
      sizeof(uint64_t) +
    _reps.capacity() * sizeof(ListRep) + _fresh.capacity() * sizeof(Fresh) +
    _picked.capacity() * sizeof(duckdb::sel_t) +
    _heads.capacity() * (sizeof(decltype(_heads)::value_type) + 1);
  if (_tail) {
    bytes += _tail->GetAllocationSize();
  }
  return bytes;
}

void ListIngest::Reset(uint64_t code_base, uint64_t running) {
  _code_base = code_base;
  _next_code = code_base;
  _last_code = code_base;
  _running = running;
  _elem_base = running;
  _sequence = true;
  _dedup = true;
  _off_rows = 0;
  _probe.clear();
  OpenWindow();
}

duckdb::Vector& ListIngest::Tail() {
  if (!_tail) {
    _tail.emplace(duckdb::LogicalType::LIST(_child_type), 0);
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

void ListIngest::ReadRows(const duckdb::UnifiedVectorFormat& parent,
                          const duckdb::list_entry_t* entries, bool cached,
                          duckdb::idx_t off, std::span<Row> rows) const {
  const duckdb::list_entry_t* before = nullptr;
  for (auto& row : rows) {
    const auto idx = parent.sel->get_index(off++);
    const auto& entry = entries[idx];
    if (&entry == before) {
      row.kind = RowKind::Repeats;
      continue;
    }
    if (!parent.validity.RowIsValid(idx)) {
      row.kind = RowKind::Null;
      continue;
    }
    if (IsKnown(cached, idx)) {
      row = {_source_codes[idx] - 1, RowKind::Known};
      continue;
    }
    const auto* previous = std::exchange(before, &entry);
    if (entry.length > STANDARD_VECTOR_SIZE) {
      row = {0, RowKind::LookUp};
    } else if (!cached && previous && previous->length == entry.length &&
               _keys.Equal(ListKeys::kSource, previous->offset, entry.offset,
                           entry.length)) {
      row.kind = RowKind::Repeats;
    } else {
      row = {_keys.Hash(entry.offset, entry.length), RowKind::LookUp};
    }
  }
}

uint64_t ListIngest::CodeOf(const duckdb::list_entry_t* entries, bool cached,
                            duckdb::idx_t idx, uint64_t hash) {
  if (IsKnown(cached, idx)) {
    _sequence = false;
    return _source_codes[idx] - 1;
  }
  const auto& entry = entries[idx];
  uint32_t rep = kNoRep;
  const bool is_new = IsNew(entry, hash, rep);
  const auto code = is_new ? _next_code++ : _code_base + _reps[rep].code;
  if (cached) {
    if (idx >= _source_codes.size()) {
      _source_codes.resize(idx + 1, 0);
    }
    _source_codes[idx] = code + 1;
  }
  if (!is_new) {
    _sequence = false;
    return code;
  }
  ++_window_lists;
  const auto first = static_cast<duckdb::sel_t>(entry.offset);
  _fresh.emplace_back(rep, _picked.size());
  _picked.append_range(
    std::views::iota(first, first + static_cast<duckdb::sel_t>(entry.length)));
  _running += entry.length;
  _ends.push_back(_running);
  return code;
}

void ListIngest::AddRows(const duckdb::UnifiedVectorFormat& parent,
                         const duckdb::list_entry_t* entries, bool cached,
                         duckdb::idx_t off, duckdb::idx_t count) {
  const auto base = _codes.size();
  _codes.resize(base + count);
  std::array<Row, kReadTogether> rows;
  uint64_t looked_up = 0;
  for (duckdb::idx_t begin = 0; begin < count; begin += rows.size()) {
    const auto block =
      std::span{rows}.first(std::min(rows.size(), count - begin));
    ReadRows(parent, entries, cached, off + begin, block);
    auto* codes = _codes.data() + base + begin;
    for (size_t i = 0; i < block.size(); ++i) {
      const auto& row = block[i];
      if (row.kind == RowKind::Null) {
        codes[i] = NullCode();
        continue;
      }
      ++_window_rows;
      if (row.kind == RowKind::LookUp) {
        looked_up =
          CodeOf(entries, cached, parent.sel->get_index(off + begin + i),
                 row.code_or_hash);
        _last_code = looked_up;
      } else {
        _last_code = row.kind == RowKind::Known ? row.code_or_hash : looked_up;
        _sequence = false;
      }
      codes[i] = _last_code;
    }
  }
}

bool ListIngest::Repetitive(const duckdb::UnifiedVectorFormat& parent,
                            const duckdb::list_entry_t* entries,
                            const duckdb::Vector& child, duckdb::idx_t off,
                            duckdb::idx_t count) {
  _off_rows += count;
  if (_off_rows < kProbeEvery) {
    return false;
  }
  _keys.SetChunk(ListKeys::kSource, child);
  _probe.reserve(kProbeLists);
  for (duckdb::idx_t i = off; i < off + count && _probe.size() < kProbeLists;
       ++i) {
    const auto idx = parent.sel->get_index(i);
    if (parent.validity.RowIsValid(idx)) {
      const auto& entry = entries[idx];
      _probe.push_back(_keys.Hash(entry.offset, entry.length));
    }
  }
  if (_probe.size() < kProbeLists) {
    return false;
  }
  absl::c_sort(_probe);
  const auto distinct =
    static_cast<size_t>(std::ranges::unique(_probe).begin() - _probe.begin());
  _probe.clear();
  _off_rows = 0;
  return distinct * 2 <= kProbeLists;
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
      _codes.push_back(NullCode());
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
    _codes.push_back(_last_code);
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
  if (id.empty() || id != _source) {
    _source = id;
    _source_codes.clear();
  }
  return true;
}

void ListIngest::Forget() {
  _source.clear();
  _source_codes.clear();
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
