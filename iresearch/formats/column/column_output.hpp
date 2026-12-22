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
#include <cstddef>
#include <cstdint>
#include <iresearch/common/types.hpp>
#include <iresearch/common/types/string_type.hpp>
#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/function/scalar/string_common.hpp>
#include <iresearch/planner/expression.hpp>
#include <iresearch/planner/table_filter.hpp>
#include <iresearch/storage/statistics/base_statistics.hpp>
#include <iresearch/storage/statistics/string_stats.hpp>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

enum class ColumnOutput : uint8_t {
  Values,
  ByteLength,
  CharLength,
  Substring,
  NonZeroLength,
};

struct OutputArgs {
  uint32_t skip = 0;
  uint32_t take = 0;

  bool operator==(const OutputArgs&) const noexcept = default;
};

inline bool IsAscii(const duckdb::BaseStatistics& stats) noexcept {
  return stats.GetType().id() == duckdb::LogicalTypeId::VARCHAR &&
         !duckdb::StringStats::CanContainUnicode(stats);
}

inline std::string_view SliceOf(std::string_view value, OutputArgs args,
                                bool ascii) noexcept {
  return ascii
           ? value.substr(std::min<size_t>(args.skip, value.size()), args.take)
           : duckdb::SubstringCodePoints(value, args.skip, args.take);
}

template<ColumnOutput O>
IRS_FORCE_INLINE auto OutputOf(std::string_view value,
                               [[maybe_unused]] OutputArgs args = {},
                               [[maybe_unused]] bool ascii = false) noexcept {
  if constexpr (O == ColumnOutput::ByteLength) {
    return static_cast<int64_t>(value.size());
  } else if constexpr (O == ColumnOutput::CharLength) {
    return static_cast<int64_t>(
      duckdb::Utf8CharacterCount(value.data(), value.size()));
  } else if constexpr (O == ColumnOutput::Substring) {
    return duckdb::string_t{SliceOf(value, args, ascii)};
  } else {
    static_assert(O == ColumnOutput::NonZeroLength);
    return int64_t{!value.empty()};
  }
}

template<ColumnOutput O>
IRS_FORCE_INLINE auto OutputOf(const duckdb::string_t& value,
                               OutputArgs args = {},
                               bool ascii = false) noexcept {
  if constexpr (O == ColumnOutput::Values) {
    return value;
  } else if constexpr (O == ColumnOutput::CharLength) {
    return duckdb::Length<duckdb::string_t, int64_t>(value);
  } else {
    return OutputOf<O>(value.AsView(), args, ascii);
  }
}

class ScanColumn {
 public:
  ScanColumn() = default;
  ScanColumn(ColumnOutput output, duckdb::LogicalType type,
             OutputArgs args = {})
    : _type{std::move(type)}, _args{args}, _output{output} {}

  static ScanColumn Values(duckdb::LogicalType type) {
    return {ColumnOutput::Values, std::move(type)};
  }

  static std::optional<ScanColumn> Of(const duckdb::Expression& expr);

  static constexpr ColumnOutput ForSegment(ColumnOutput output,
                                           bool ascii) noexcept {
    return output == ColumnOutput::CharLength && ascii
             ? ColumnOutput::ByteLength
             : output;
  }

  ColumnOutput Output() const noexcept { return _output; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  OutputArgs Args() const noexcept { return _args; }
  bool Derived() const noexcept { return _output != ColumnOutput::Values; }

  void Derive(const duckdb::Vector& values, duckdb::idx_t from,
              duckdb::idx_t count, duckdb::Vector& out, duckdb::idx_t at,
              bool ascii) const {
    SDB_ASSERT(Derived());
    if (_output == ColumnOutput::Substring && &out != &values) {
      duckdb::StringVector::AddHeapReference(out, values);
    }
    Resolve(ForSegment(_output, ascii), [&]<ColumnOutput O>() IRS_FORCE_INLINE {
      if constexpr (O != ColumnOutput::Values) {
        Map(values, from, count, out, at,
            [args = _args, ascii](const duckdb::string_t& value)
              IRS_FORCE_INLINE { return OutputOf<O>(value, args, ascii); });
      }
    });
  }

  void Copy(const duckdb::Vector& source, duckdb::idx_t from,
            duckdb::idx_t count, duckdb::Vector& out, duckdb::idx_t at) const {
    if (Derived()) {
      Derive(source, from, count, out, at, false);
      return;
    }
    out.Copy(source, *duckdb::FlatVector::IncrementalSelectionVector(),
             from + count, from, at, count);
  }

  bool operator==(const ScanColumn&) const = default;

 private:
  template<typename F>
  static void Map(const duckdb::Vector& values, duckdb::idx_t from,
                  duckdb::idx_t count, duckdb::Vector& out, duckdb::idx_t at,
                  F&& map) {
    using T = decltype(map(duckdb::string_t{}));
    auto* data = duckdb::FlatVector::GetDataMutable<T>(out) + at;
    auto& validity = duckdb::FlatVector::ValidityMutable(out);
    if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
        duckdb::FlatVector::Validity(values).CannotHaveNull() &&
        validity.CannotHaveNull()) {
      const auto* strings =
        duckdb::FlatVector::GetData<duckdb::string_t>(values) + from;
      for (duckdb::idx_t i = 0; i < count; ++i) {
        data[i] = map(strings[i]);
      }
      return;
    }
    duckdb::UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    const auto* strings =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto row = format.sel->get_index(from + i);
      if (format.validity.RowIsValid(row)) {
        data[i] = map(strings[row]);
        validity.SetValid(at + i);
      } else {
        validity.SetInvalid(at + i);
      }
    }
  }

  duckdb::LogicalType _type;
  OutputArgs _args;
  ColumnOutput _output = ColumnOutput::Values;
};

struct ScanFilter {
  static std::optional<ScanFilter> Of(const duckdb::Expression& expr);

  bool TestsEmptiness() const noexcept {
    return input.Output() == ColumnOutput::NonZeroLength;
  }
  bool AnsweredBy(const ScanColumn& column) const noexcept;

  ScanColumn input;
  std::unique_ptr<duckdb::TableFilter> filter;
};

}  // namespace irs
