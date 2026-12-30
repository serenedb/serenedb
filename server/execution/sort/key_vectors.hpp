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

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs {

class KeyVectors {
 public:
  struct Column {
    duckdb::UnifiedVectorFormat format;
    duckdb::PhysicalType type;
    uint64_t flip;
    std::array<uint64_t, 2> null_words;
    bool nulls_first;
  };

  class Values {
   public:
    struct Source {
      uint32_t column = 0;
      uint32_t part = 0;
    };

    explicit Values(const Column* columns) : _columns{columns} {}

    template<typename Use>
    void With(const Source& source, Use&& use) const {
      const Column& column = _columns[source.column];
      if (source.part == kNullRank) {
        use([&format = column.format,
             nulls_first = column.nulls_first](uint64_t row) {
          const bool is_valid =
            format.validity.RowIsValid(format.sel->get_index(row));
          return uint64_t{is_valid == nulls_first};
        });
        return;
      }
      const uint64_t null_word = column.null_words[source.part];
      irs::Resolve<duckdb::FixedWidthTypes>(
        column.type, [&]<typename T> IRS_FORCE_INLINE {
          if (source.part == 0) {
            WithOrderedWords<0, T>(column.format, column.flip, null_word, use);
          } else if constexpr (kOrderedWords<T> == 2) {
            WithOrderedWords<1, T>(column.format, column.flip, null_word, use);
          }
        });
    }

    const duckdb::string_t* Text(const Source& source, uint64_t row) const {
      const auto& format = _columns[source.column].format;
      const auto at = format.sel->get_index(row);
      return format.validity.RowIsValid(at)
               ? duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
                   format) +
                   at
               : nullptr;
    }

   private:
    const Column* _columns;
  };

  using Plan = ordering::KeyPlan<Values>;
  using Keys = Plan::Keys;
  using Rows = Plan::Rows;

  KeyVectors(std::span<const duckdb::LogicalType> types,
             std::span<const duckdb::OrderModifiers> modifiers,
             std::span<const KeyRange> ranges);

  void ClearRanges();
  void FitRanges(size_t begin, size_t end);
  bool WidenRanges(size_t begin, size_t end);
  bool ShareRanges(KeyVectors& other);
  void TakeRanges(const KeyVectors& other) { SetRanges(other._ranges); }

  KeyVectors(const KeyVectors&) = delete;
  KeyVectors& operator=(const KeyVectors&) = delete;

  void Set(size_t column, const duckdb::Vector& values) {
    values.ToUnifiedFormat(_columns[column].format);
  }

  Keys SortKeys() const { return _plan.SortKeys(); }
  Rows KeyRows() const { return Rows{_plan}; }

 private:
  std::vector<KeyRange> MeasureRanges(size_t begin, size_t end) const;
  void SetRanges(std::vector<KeyRange> ranges);

  std::vector<Column> _columns;
  const std::vector<duckdb::OrderModifiers> _modifiers;
  std::vector<KeyRange> _ranges;
  Plan _plan;
  const bool _fits_one_word;
};

}  // namespace irs
