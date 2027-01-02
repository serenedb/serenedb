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

#include "iresearch/formats/ann_entries.hpp"

#include <algorithm>

#include "iresearch/formats/column/codecs/codec.hpp"
#include "iresearch/formats/column/hot_reader.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/type_limits.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/unified_format.hpp"

namespace irs {
namespace {

constexpr uint64_t kMaxEntries = doc_limits::kMaxDocs;

void CheckLimit(uint64_t count) {
  if (count > kMaxEntries) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    ERR_MSG("A segment of a vector index holds at most ",
                            kMaxEntries, " vectors"));
  }
}

void ScanAll(const ColumnReader& column, ReadContext& ctx,
             const duckdb::LogicalType& type, auto scan, auto visit) {
  ColumnReader::VectorScratch scratch{type};
  auto state = column.InitScan(ctx);
  for (uint64_t row = 0; row < column.RowCount();) {
    const auto want =
      std::min<uint64_t>(STANDARD_VECTOR_SIZE, column.RowCount() - row);
    auto& out = scratch.Reset();
    const auto got = scan(state, out, want);
    if (got == 0 || got > want) [[unlikely]] {
      codecs::ThrowCorrupted("list", "invalid list scan length");
    }
    visit(row, out, got);
    row += got;
  }
}

void FindNulls(const ColumnReader& column, ReadContext& ctx, uint64_t width,
               std::vector<uint32_t>& invalid) {
  const bool nested = column.Type().IsNested();
  const auto* nulls = nested ? column.Validity() : &column;
  if (!nulls || !nulls->MergedStatistics().CanHaveNull()) {
    return;
  }
  ScanAll(
    *nulls, ctx, nested ? duckdb::LogicalType::UBIGINT : column.Type(),
    [&](auto& state, auto& out, auto count) {
      return nulls->ScanCount(state, out, count, 0);
    },
    [&](uint64_t first, const duckdb::Vector& out, uint64_t count) {
      const auto& mask = duckdb::FlatVector::Validity(out);
      if (mask.CheckAllValid(count)) {
        return;
      }
      for (uint64_t i = 0; i < count; ++i) {
        if (!mask.RowIsValid(i)) {
          const auto token = static_cast<uint32_t>((first + i) / width);
          if (invalid.empty() || invalid.back() != token) {
            invalid.push_back(token);
          }
        }
      }
    });
}

bool AllValid(const duckdb::UnifiedVectorFormat& tokens,
              const duckdb::UnifiedVectorFormat& values, uint64_t first,
              uint64_t end, uint64_t d) {
  if (tokens.validity.CannotHaveNull() && values.validity.CannotHaveNull()) {
    return true;
  }
  if (!tokens.sel->IsSet() && !values.sel->IsSet()) {
    return tokens.validity.CheckAllValid(end, first) &&
           values.validity.CheckAllValid(end * d, first * d);
  }
  for (auto i = first; i < end; ++i) {
    const auto token = tokens.sel->get_index(i);
    if (!tokens.validity.RowIsValid(token)) {
      return false;
    }
    for (auto j = token * d; j < (token + 1) * d; ++j) {
      if (!values.validity.RowIsValid(values.sel->get_index(j))) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace

AnnEntries::AnnEntries(const ColumnReader& list, ReadContext& ctx) {
  CheckLimit(list.RowCount());
  _ranges.reserve(list.RowCount());
  if (list.InMemory()) {
    ReadHot(list, ctx);
  } else {
    ReadStored(list, ctx);
  }
}

void AnnEntries::ReadHot(const ColumnReader& list, ReadContext& ctx) {
  const auto chunks = utils::downCast<HotColumnReader>(list).Chunks();
  StagedColumn vectors{.id = list.Id(),
                       .type = duckdb::ListType::GetChildType(list.Type())};
  const auto d = duckdb::ArrayType::GetSize(vectors.type);
  vectors.chunks.reserve(chunks.size());
  uint64_t base = 0;
  for (const auto& chunk : chunks) {
    const auto& arrays = duckdb::ListVector::GetChild(chunk.data);
    const auto count = duckdb::ListVector::GetListSize(chunk.data);
    CheckLimit(base + count);
    duckdb::UnifiedVectorFormat lists;
    duckdb::UnifiedVectorFormat tokens;
    duckdb::UnifiedVectorFormat values;
    chunk.data.ToUnifiedFormat(lists);
    arrays.ToUnifiedFormat(tokens);
    duckdb::ArrayVector::GetChild(arrays).ToUnifiedFormat(values);
    const auto* entries = lists.GetData<duckdb::list_entry_t>();
    for (duckdb::idx_t i = 0; i < chunk.count; ++i) {
      const auto pos = lists.sel->get_index(i);
      if (!lists.validity.RowIsValid(pos)) {
        _ranges.emplace_back(0, 0);
        continue;
      }
      const auto [first, length] = entries[pos];
      const auto end = first + length;
      SDB_ASSERT(end <= count);
      if (!AllValid(tokens, values, first, end, d)) {
        _invalid.push_back(static_cast<doc_id_t>(_ranges.size()));
      }
      _ranges.emplace_back(static_cast<uint32_t>(base + first),
                           static_cast<uint32_t>(base + end));
    }
    if (count != 0) {
      vectors.chunks.emplace_back(duckdb::Vector::Ref(arrays), count);
      base += count;
    }
  }
  _hot = HotColumnReader::Make(std::move(vectors), nullptr);
  _vectors = _hot.get();
}

void AnnEntries::ReadStored(const ColumnReader& list, ReadContext& ctx) {
  _vectors = list.Child();
  const auto& ends = ListEndsColumn(list);
  const auto lists = ends.RowCount();
  CheckLimit(lists);
  CheckLimit(_vectors->RowCount());
  _list_first.reserve(lists + 1);
  _list_first.push_back(0);
  ScanAll(
    ends, ctx, duckdb::LogicalType::UBIGINT,
    [&](auto& state, auto& out, auto count) {
      return ScanListEnds(list, state, out, count);
    },
    [&](uint64_t, const duckdb::Vector& out, uint64_t count) {
      const auto* data = duckdb::FlatVector::GetData<uint64_t>(out);
      for (uint64_t i = 0; i < count; ++i) {
        if (data[i] < _list_first.back() || data[i] > Count()) [[unlikely]] {
          codecs::ThrowCorrupted("list", "end out of range");
        }
        _list_first.push_back(static_cast<uint32_t>(data[i]));
      }
    });
  if (_list_first.back() != Count()) [[unlikely]] {
    codecs::ThrowCorrupted("list", "list ends do not cover the vector column");
  }
  std::vector<uint32_t> invalid;
  FindNulls(*_vectors, ctx, 1, invalid);
  FindNulls(*_vectors->Child(), ctx, _vectors->ArraySize(), invalid);
  _rows_first.assign(lists + 1, 0);
  std::vector<uint32_t> codes;
  codes.reserve(list.RowCount());
  ScanAll(
    list, ctx, duckdb::LogicalType::UBIGINT,
    [&](auto& state, auto& out, auto count) {
      return ScanListCodes(list, state, out, count);
    },
    [&](uint64_t, const duckdb::Vector& out, uint64_t count) {
      const auto* data = duckdb::FlatVector::GetData<uint64_t>(out);
      const auto& mask = duckdb::FlatVector::Validity(out);
      for (uint64_t i = 0; i < count; ++i) {
        if (!mask.RowIsValid(i)) {
          codes.push_back(static_cast<uint32_t>(lists));
          _ranges.emplace_back(0, 0);
          continue;
        }
        const auto code = data[i];
        if (code >= lists) [[unlikely]] {
          codecs::ThrowCorrupted("list", "code out of range");
        }
        codes.push_back(static_cast<uint32_t>(code));
        ++_rows_first[code];
        _ranges.emplace_back(_list_first[code], _list_first[code + 1]);
      }
    });
  for (size_t i = 1; i < _rows_first.size(); ++i) {
    _rows_first[i] += _rows_first[i - 1];
  }
  _rows.resize(_rows_first.back());
  for (size_t row = codes.size(); row != 0; --row) {
    if (const auto code = codes[row - 1]; code != lists) {
      _rows[--_rows_first[code]] = static_cast<uint32_t>(row - 1);
    }
  }
  if (!invalid.empty()) {
    absl::c_sort(invalid);
    uint32_t end = 0;
    for (const auto token : invalid) {
      if (token < end) {
        continue;
      }
      const auto rows = RowsOf(token);
      if (!rows.empty()) {
        _invalid.append_range(rows);
        end = End(rows.front());
      }
    }
    absl::c_sort(_invalid);
  }
}

}  // namespace irs
