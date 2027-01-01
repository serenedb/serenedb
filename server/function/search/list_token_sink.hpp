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

#include <algorithm>
#include <limits>
#include <vector>

#include "iresearch/analysis/token_sinks.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/string.hpp"

namespace sdb::connector {

class ListTokenSink final : public irs::TokenConsumer, public irs::RejectSink {
 public:
  ListTokenSink(duckdb::Vector& result, duckdb::VectorType type, uint32_t rows,
                irs::TokenSink& writer)
    : _result{[&] -> duckdb::Vector& {
        result.SetVectorType(type);
        return result;
      }()},
      _entries{
        duckdb::FlatVector::GetDataMutable<duckdb::list_entry_t>(result)},
      _validity{result.BufferMutable().GetValidityMask()},
      _writer{writer} {
    duckdb::ListVector::SetListSize(_result, 0);
    std::fill_n(_entries, rows, duckdb::list_entry_t{0, 0});
    _writer.Discard();
    _writer.Bind(*this, nullptr);
    _writer.BindRejects(this);
  }

  ~ListTokenSink() {
    _writer.BindRejects(nullptr);
    duckdb::ListVector::SetListSize(_result, _offset);
  }

  void SetNull(uint32_t row) { _validity.SetInvalid(row); }

  void FillRows(irs::analysis::Tokenizer& tokenizer,
                const duckdb::Vector& source,
                const duckdb::UnifiedVectorFormat& values, uint32_t count) {
    _rows = nullptr;
    _row_ends = nullptr;
    _reject_rows = true;
    Fill(tokenizer, source, values, count);
  }

  void FillElements(irs::analysis::Tokenizer& tokenizer,
                    const duckdb::Vector& source,
                    const duckdb::UnifiedVectorFormat& values, uint32_t count,
                    const uint32_t* row_ends) {
    _rows = nullptr;
    _row_ends = row_ends;
    _reject_rows = false;
    Fill(tokenizer, source, values, count);
  }

  void FillGroup(irs::analysis::Tokenizer& tokenizer,
                 const duckdb::Vector& source,
                 const duckdb::UnifiedVectorFormat& values, uint32_t count,
                 const uint32_t* rows, bool reject_rows) {
    _rows = rows;
    _row_ends = nullptr;
    _reject_rows = reject_rows;
    Fill(tokenizer, source, values, count);
  }

  template<typename ForEachRow>
  void FillTokenLists(irs::analysis::Tokenizer& tokenizer,
                      ForEachRow&& for_each_row) {
    _rows = nullptr;
    _row_ends = nullptr;
    _reject_rows = true;
    _values = nullptr;
    _row = kNoRow;
    _cursor = 0;
    for_each_row([&](uint32_t row, std::span<const duckdb::string_t> tokens) {
      tokenizer.FillTokens(tokens, row, _writer);
    });
    _writer.Finish();
  }

  void Consume(irs::TokenBatch& batch, irs::DocRuns runs) final {
    auto& child = duckdb::ListVector::GetChildMutable(_result);
    const auto needed = _offset + batch.count;
    if (needed > duckdb::ListVector::GetListCapacity(_result)) {
      duckdb::ListVector::SetListSize(_result, _offset);
      duckdb::ListVector::Reserve(_result, needed * 2);
    }
    auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(child);
    const auto* data =
      _values ? duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(*_values)
              : nullptr;
    uint32_t t = 0;
    for (const auto& run : runs) {
      const uint32_t v = run.doc;
      const auto row = RowOf(v);
      if (row != _row) {
        _row = row;
        _entries[row].offset = _offset;
      }
      const char* begin = nullptr;
      const char* end = nullptr;
      if (data) {
        const auto& value = data[_values->sel->get_index(v)];
        begin = value.GetData();
        end = begin + value.GetSize();
      }
      for (uint32_t k = 0; k < run.ntokens; ++k) {
        const auto& term = batch.terms[t++];
        const char* bytes = term.GetData();
        const auto size = term.GetSize();
        if (term.IsInlined() ||
            (begin && bytes >= begin && bytes + size <= end)) {
          out[_offset++] = term;
        } else {
          out[_offset++] =
            duckdb::StringVector::AddStringOrBlob(child, bytes, size);
        }
      }
      _entries[row].length += run.ntokens;
    }
  }

  void OnReject(irs::doc_id_t doc) final {
    if (_reject_rows) {
      _validity.SetInvalid(RowOf(doc));
    }
  }

 private:
  static constexpr uint32_t kNoRow = std::numeric_limits<uint32_t>::max();

  void Fill(irs::analysis::Tokenizer& tokenizer, const duckdb::Vector& source,
            const duckdb::UnifiedVectorFormat& values, uint32_t count) {
    if (count == 0) {
      return;
    }
    _values = &values;
    _row = kNoRow;
    _cursor = 0;
    duckdb::StringVector::AddHeapReference(
      duckdb::ListVector::GetChildMutable(_result), source);
    tokenizer.Fill(values, count, irs::doc_limits::kMin, _writer,
                   {irs::TokenLayout::Terms, {}});
    _writer.Finish();
  }

  uint32_t RowOf(uint32_t v) noexcept {
    if (_rows) {
      return _rows[v];
    }
    if (_row_ends) {
      while (v >= _row_ends[_cursor]) {
        ++_cursor;
      }
      return _cursor;
    }
    return v;
  }

  duckdb::Vector& _result;
  duckdb::list_entry_t* _entries;
  duckdb::ValidityMask& _validity;
  irs::TokenSink& _writer;
  duckdb::idx_t _offset = 0;
  const duckdb::UnifiedVectorFormat* _values = nullptr;
  const uint32_t* _rows = nullptr;
  const uint32_t* _row_ends = nullptr;
  uint32_t _row = kNoRow;
  uint32_t _cursor = 0;
  bool _reject_rows = true;
};

inline duckdb::UnifiedVectorFormat SliceFormat(
  const duckdb::UnifiedVectorFormat& fmt, const duckdb::SelectionVector& sel) {
  duckdb::UnifiedVectorFormat slice;
  slice.sel = &sel;
  slice.data = fmt.data;
  slice.physical_type = fmt.physical_type;
  slice.validity = fmt.validity;
  return slice;
}

inline void TokenizeRows(irs::analysis::Tokenizer& tokenizer,
                         irs::TokenSink& writer, const duckdb::Vector& input,
                         duckdb::idx_t count, duckdb::Vector& result) {
  const bool constant =
    input.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  const auto rows = static_cast<uint32_t>(constant ? 1 : count);
  ListTokenSink sink{result,
                     constant ? duckdb::VectorType::CONSTANT_VECTOR
                              : duckdb::VectorType::FLAT_VECTOR,
                     rows, writer};
  if (constant && duckdb::ConstantVector::IsNull(input)) {
    sink.SetNull(0);
    return;
  }
  duckdb::UnifiedVectorFormat values;
  input.ToUnifiedFormat(values);
  irs::analysis::ForEachInvalidRow(values, rows, [&](uint32_t r) {
    sink.SetNull(r);
    return true;
  });
  sink.FillRows(tokenizer, input, values, rows);
}

inline void TokenizeListRows(irs::analysis::Tokenizer& tokenizer,
                             irs::TokenSink& writer,
                             const duckdb::Vector& input, duckdb::idx_t count,
                             duckdb::Vector& result) {
  const bool constant =
    input.GetVectorType() == duckdb::VectorType::CONSTANT_VECTOR;
  const auto rows = static_cast<uint32_t>(constant ? 1 : count);
  ListTokenSink sink{result,
                     constant ? duckdb::VectorType::CONSTANT_VECTOR
                              : duckdb::VectorType::FLAT_VECTOR,
                     rows, writer};
  duckdb::UnifiedVectorFormat lists;
  input.ToUnifiedFormat(lists);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(lists);
  const auto& child = duckdb::ListVector::GetChild(input);
  duckdb::UnifiedVectorFormat elements;
  child.ToUnifiedFormat(elements);

  irs::TrackedVector<uint32_t> ends(rows);
  bool contiguous = true;
  duckdb::idx_t first = 0;
  duckdb::idx_t total = 0;
  for (uint32_t r = 0; r < rows; ++r) {
    const auto idx = lists.sel->get_index(r);
    if (lists.validity.RowIsValid(idx)) {
      const auto& entry = entries[idx];
      if (total == 0) {
        first = entry.offset;
      }
      contiguous &= entry.length == 0 || entry.offset == first + total;
      total += entry.length;
    } else {
      sink.SetNull(r);
    }
    ends[r] = static_cast<uint32_t>(total);
  }
  if (total == 0) {
    return;
  }
  if (contiguous && first == 0) {
    sink.FillElements(tokenizer, child, elements, static_cast<uint32_t>(total),
                      ends.data());
    return;
  }
  duckdb::SelectionVector sel{total};
  duckdb::idx_t k = 0;
  for (uint32_t r = 0; r < rows; ++r) {
    const auto idx = lists.sel->get_index(r);
    if (!lists.validity.RowIsValid(idx)) {
      continue;
    }
    const auto& entry = entries[idx];
    for (auto j = entry.offset; j < entry.offset + entry.length; ++j) {
      sel.set_index(k++, elements.sel->get_index(j));
    }
  }
  sink.FillElements(tokenizer, child, SliceFormat(elements, sel),
                    static_cast<uint32_t>(total), ends.data());
}

}  // namespace sdb::connector
