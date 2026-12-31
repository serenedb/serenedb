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
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/immutable_strings.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/struct.hpp"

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
      break;
  }
}

ListIngest::ListIngest(const duckdb::LogicalType& type, bool borrow,
                       uint64_t code_base, uint64_t running)
  : _child_type{duckdb::ListType::GetChildType(type)}, _borrow{borrow} {
  Reset(code_base, running);
}

void ListIngest::AddNulls(duckdb::idx_t count) {
  const auto base = _codes.size();
  _codes.resize(base + count);
  NumberNulls(std::span{_codes}.subspan(base));
}

void ListIngest::NumberNulls(std::span<uint64_t> codes) {
  if (!_sequence) {
    absl::c_fill(codes, _last_code);
    return;
  }
  absl::c_iota(codes, _next_code);
  _ends.insert(_ends.end(), codes.size(), _running);
  _next_code += codes.size();
  _last_code = _next_code - 1;
}

void ListIngest::Add(const duckdb::Vector& vec, duckdb::idx_t off,
                     duckdb::idx_t count) {
  duckdb::UnifiedVectorFormat parent;
  vec.ToUnifiedFormat(parent);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(parent);
  const auto& child = duckdb::ListVector::GetChild(vec);
  if (!_dedup) {
    if (!Repetitive(vec, parent, off, count)) {
      AddDistinct(parent, entries, child, off, count);
      return;
    }
    _dedup = true;
    OpenWindow();
  }
  _keys.SetChunk(ListKeys::kSource, child);
  _fresh.clear();
  _picked.clear();
  AddRows(vec, parent, entries, off, count);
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
    (_codes.capacity() + _ends.capacity() + _probe.capacity()) *
      sizeof(uint64_t) +
    _source_codes.capacity() * sizeof(SourceCode) +
    _reps.capacity() * sizeof(ListRep) + _fresh.capacity() * sizeof(Fresh) +
    (_picked.capacity() + _lookups.capacity()) * sizeof(duckdb::sel_t) +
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

void ListIngest::AddTrackedRows(const duckdb::Vector& vec,
                                const duckdb::UnifiedVectorFormat& parent,
                                const duckdb::list_entry_t* entries,
                                duckdb::idx_t off, std::span<uint64_t> codes) {
  _lookups.clear();
  for (size_t i = 0; i < codes.size(); ++i) {
    const auto row = off + i;
    const auto idx = parent.sel->get_index(row);
    if (IsKnown(idx)) {
      continue;
    }
    if (idx >= _source_codes.size()) {
      _source_codes.resize(idx + 1);
    }
    _source_codes[idx] = {.source = _source_number, .code = kNullList};
    if (parent.validity.RowIsValid(idx)) {
      _lookups.push_back(static_cast<duckdb::sel_t>(row));
    }
  }
  std::array<duckdb::sel_t, kHashedTogether> hashed;
  for (size_t at = 0; at < _lookups.size(); at += kHashedTogether) {
    const auto rows = std::span{_lookups}.subspan(
      at, std::min(kHashedTogether, _lookups.size() - at));
    size_t count = 0;
    for (const auto row : rows) {
      const auto& entry = entries[parent.sel->get_index(row)];
      hashed[count] = row;
      count += entry.length <= STANDARD_VECTOR_SIZE;
    }
    auto hash = HashRows(vec, std::span{hashed}.first(count)).begin();
    for (const auto row : rows) {
      const auto idx = parent.sel->get_index(row);
      const auto& entry = entries[idx];
      const auto code = entry.length > STANDARD_VECTOR_SIZE
                          ? NewCode(entry, kNoRep)
                          : CodeOf(entry, *hash++);
      _source_codes[idx].code = static_cast<uint32_t>(code - _code_base);
    }
  }
  auto last = _last_code;
  uint64_t lists = 0;
  for (size_t i = 0; i < codes.size(); ++i) {
    const auto code = _source_codes[parent.sel->get_index(off + i)].code;
    const bool is_list = code != kNullList;
    last = is_list ? _code_base + code : last;
    codes[i] = last;
    lists += is_list;
  }
  _last_code = last;
  _window_rows += lists;
  _sequence = _sequence && _lookups.size() == lists;
}

void ListIngest::ReadRuns(const duckdb::UnifiedVectorFormat& parent,
                          const duckdb::list_entry_t* entries, bool is_tracked,
                          duckdb::idx_t off, size_t count, Block& block) {
  size_t runs = 0;
  size_t lookups = 0;
  size_t nulls = 0;
  auto last_kind = RunKind::Null;
  const auto* last_list = block.last_list;
  const auto open = [&](size_t begin, RunKind kind) {
    block.runs[runs++] = {.begin = static_cast<uint16_t>(begin), .kind = kind};
    last_kind = kind;
  };
  for (size_t i = 0; i < count; ++i) {
    const auto idx = parent.sel->get_index(off + i);
    if (!parent.validity.RowIsValid(idx)) {
      ++nulls;
      if (runs == 0 || (_sequence && last_kind != RunKind::Null)) {
        open(i, RunKind::Null);
      }
      continue;
    }
    if (is_tracked) {
      if (IsKnown(idx)) {
        open(i, RunKind::Known);
        continue;
      }
      if (idx >= _source_codes.size()) {
        _source_codes.resize(idx + 1);
      }
      _source_codes[idx].source = _source_number;
    }
    const auto& entry = entries[idx];
    const auto* before = std::exchange(last_list, &entry);
    if (entry.length > STANDARD_VECTOR_SIZE) {
      open(i, RunKind::TooLong);
    } else if (is_tracked || !before || before->length != entry.length ||
               !_keys.Equal(ListKeys::kSource, before->offset, entry.offset,
                            entry.length)) {
      block.lookups[lookups++] = static_cast<duckdb::sel_t>(off + i);
      open(i, RunKind::LookUp);
    } else if (last_kind == RunKind::Null) {
      open(i, RunKind::Repeats);
    }
  }
  block.runs[runs].begin = static_cast<uint16_t>(count);
  block.run_count = runs;
  block.lookup_count = lookups;
  block.null_count = nulls;
  block.last_list = last_list;
}

std::span<const duckdb::hash_t> ListIngest::HashRows(
  const duckdb::Vector& vec, std::span<duckdb::sel_t> rows) {
  if (rows.empty()) {
    return {};
  }
  if (!_hashes) {
    _hashes.emplace(duckdb::LogicalType::HASH, kHashedTogether);
  }
  const duckdb::Vector picked{
    vec, duckdb::SelectionVector{rows.data(), rows.size()}, rows.size()};
  duckdb::VectorOperations::Hash(picked, *_hashes, rows.size());
  auto* hashes = duckdb::FlatVector::GetDataMutable<duckdb::hash_t>(*_hashes);
  if (_hashes->GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR) {
    std::fill_n(hashes + 1, rows.size() - 1, hashes[0]);
  }
  return {hashes, rows.size()};
}

uint64_t ListIngest::CodeOf(const duckdb::list_entry_t& entry, uint64_t hash) {
  auto& head =
    _heads.try_emplace(containers::HashKey{hash}, kNoRep).first->second;
  for (auto rep = head; rep != kNoRep; rep = _reps[rep].next) {
    if (Matches(rep, entry)) {
      _sequence = false;
      return _code_base + _reps[rep].code;
    }
  }
  const auto rep = static_cast<uint32_t>(_reps.size());
  _reps.emplace_back(entry.offset, ListKeys::kSource, entry.length,
                     _next_code - _code_base, head);
  head = rep;
  return NewCode(entry, rep);
}

uint64_t ListIngest::NewCode(const duckdb::list_entry_t& entry, uint32_t rep) {
  ++_window_lists;
  const auto first = static_cast<duckdb::sel_t>(entry.offset);
  _fresh.emplace_back(rep, _picked.size());
  _picked.append_range(
    std::views::iota(first, first + static_cast<duckdb::sel_t>(entry.length)));
  _running += entry.length;
  _ends.push_back(_running);
  return _next_code++;
}

void ListIngest::AddRows(const duckdb::Vector& vec,
                         const duckdb::UnifiedVectorFormat& parent,
                         const duckdb::list_entry_t* entries, duckdb::idx_t off,
                         duckdb::idx_t count) {
  const bool is_tracked = TrackSource(vec);
  const auto base = _codes.size();
  _codes.resize(base + count);
  const auto codes = std::span{_codes}.subspan(base);
  if (is_tracked && (!_sequence || parent.validity.CannotHaveNull())) {
    AddTrackedRows(vec, parent, entries, off, codes);
    return;
  }
  Block block;
  uint64_t list_code = 0;
  for (duckdb::idx_t at = 0; at < count; at += kHashedTogether) {
    const auto rows = std::min<size_t>(kHashedTogether, count - at);
    ReadRuns(parent, entries, is_tracked, off + at, rows, block);
    _window_rows += rows - block.null_count;
    auto hash =
      HashRows(vec, std::span{block.lookups}.first(block.lookup_count)).begin();
    for (size_t i = 0; i < block.run_count; ++i) {
      const auto [begin, kind] = block.runs[i];
      const auto run =
        codes.subspan(at + begin, block.runs[i + 1].begin - begin);
      const auto idx = parent.sel->get_index(off + at + begin);
      switch (kind) {
        case RunKind::Null:
          NumberNulls(run);
          continue;
        case RunKind::Known:
          _last_code = KnownCode(idx);
          _sequence = false;
          break;
        case RunKind::Repeats:
          _last_code = list_code;
          _sequence = false;
          break;
        case RunKind::TooLong:
        case RunKind::LookUp:
          list_code = kind == RunKind::TooLong ? NewCode(entries[idx], kNoRep)
                                               : CodeOf(entries[idx], *hash++);
          _last_code = list_code;
          if (is_tracked) {
            _source_codes[idx].code =
              static_cast<uint32_t>(list_code - _code_base);
          }
          break;
      }
      run.front() = _last_code;
      if (run.size() > 1) {
        absl::c_fill(run.subspan(1), _last_code);
        _sequence = false;
      }
    }
  }
}

bool ListIngest::Repetitive(const duckdb::Vector& vec,
                            const duckdb::UnifiedVectorFormat& parent,
                            duckdb::idx_t off, duckdb::idx_t count) {
  static_assert(kProbeLists <= kHashedTogether);
  _off_rows += count;
  if (_off_rows < kProbeEvery) {
    return false;
  }
  std::array<duckdb::sel_t, kProbeLists> rows;
  size_t probed = 0;
  for (duckdb::idx_t i = off;
       i < off + count && _probe.size() + probed < kProbeLists; ++i) {
    if (parent.validity.RowIsValid(parent.sel->get_index(i))) {
      rows[probed++] = static_cast<duckdb::sel_t>(i);
    }
  }
  _probe.append_range(HashRows(vec, std::span{rows}.first(probed)));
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
  switch (vec.GetVectorType()) {
    case duckdb::VectorType::CONSTANT_VECTOR:
      _source.clear();
      ++_source_number;
      return true;
    case duckdb::VectorType::DICTIONARY_VECTOR:
      if (const auto& id = duckdb::DictionaryVector::DictionaryId(vec);
          id.empty() || id != _source) {
        _source = id;
        ++_source_number;
      }
      return true;
    default:
      return false;
  }
}

void ListIngest::Forget() {
  _source.clear();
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
