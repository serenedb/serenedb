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

#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/common/type_util.hpp"
#include "iresearch/common/types.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/unified_vector_format.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/utils/ordering/key_plan.hpp"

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
    static constexpr uint32_t kNullRank = 2;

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
      duckdb::VisitPhysicalType(column.type, [&]<typename T>() {
        if (source.part == 0) {
          WithWords<0, T>(column, use);
        } else if constexpr (kOrderedWords<T> == 2) {
          WithWords<1, T>(column, use);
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
    template<size_t Part, typename T, typename Use>
    static void WithWords(const Column& column, Use& use) {
      const auto& format = column.format;
      const auto& sel = *format.sel;
      const T* const data = duckdb::UnifiedVectorFormat::GetData<T>(format);
      const uint64_t flip = column.flip;
      if (format.validity.CannotHaveNull()) {
        use([&sel, data, flip](uint64_t row) {
          return OrderedWord<Part>(data[sel.get_index(row)]) ^ flip;
        });
        return;
      }
      use([&sel, &validity = format.validity, data, flip,
           null_word = column.null_words[Part]](uint64_t row) {
        const auto at = sel.get_index(row);
        return validity.RowIsValid(at) ? OrderedWord<Part>(data[at]) ^ flip
                                       : null_word;
      });
    }

    const Column* _columns;
  };

  using Plan = ordering::KeyPlan<Values>;
  using Keys = Plan::Keys;
  using Rows = Plan::Rows;

  KeyVectors(std::span<const duckdb::LogicalType> types,
             std::span<const duckdb::OrderModifiers> modifiers,
             std::span<const KeyRange> ranges);

  KeyVectors(const KeyVectors&) = delete;
  KeyVectors& operator=(const KeyVectors&) = delete;

  void Set(size_t column, const duckdb::Vector& values) {
    values.ToUnifiedFormat(_columns[column].format);
  }

  Keys SortKeys() const { return _plan.SortKeys(); }
  Rows KeyRows() const { return Rows{_plan}; }

 private:
  std::vector<Column> _columns;
  Plan _plan;
};

}  // namespace irs
