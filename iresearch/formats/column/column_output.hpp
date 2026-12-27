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

#include <absl/base/optimization.h>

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
#include <limits>
#include <memory>
#include <optional>
#include <string_view>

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

struct Answer {
  explicit operator bool() const noexcept { return sum || bounds; }

  bool sum = false;
  bool bounds = false;
};

struct OutputArgs {
  uint32_t skip = 0;
  uint32_t take = 0;
  uint32_t uncut = 0;
  bool ascii = false;

  bool operator==(const OutputArgs&) const noexcept = default;
};

IRS_FORCE_INLINE inline void PrefetchText(const char* text,
                                          uint64_t bytes) noexcept {
  __builtin_prefetch(text);
  for (uint64_t at = ABSL_CACHELINE_SIZE -
                     reinterpret_cast<uintptr_t>(text) % ABSL_CACHELINE_SIZE;
       at < bytes; at += ABSL_CACHELINE_SIZE) {
    __builtin_prefetch(text + at);
  }
}

IRS_FORCE_INLINE inline std::string_view SliceOf(std::string_view value,
                                                 OutputArgs args) noexcept {
  return args.ascii
           ? value.substr(std::min<size_t>(args.skip, value.size()), args.take)
           : duckdb::SubstringCodePoints(value, args.skip, args.take);
}

template<ColumnOutput O>
IRS_FORCE_INLINE auto OutputOf(std::string_view value,
                               [[maybe_unused]] OutputArgs args = {}) noexcept {
  if constexpr (O == ColumnOutput::ByteLength) {
    return static_cast<int64_t>(value.size());
  } else if constexpr (O == ColumnOutput::CharLength) {
    return static_cast<int64_t>(
      duckdb::Utf8CharacterCount(value.data(), value.size()));
  } else if constexpr (O == ColumnOutput::Substring) {
    return duckdb::string_t{SliceOf(value, args)};
  } else {
    static_assert(O == ColumnOutput::NonZeroLength);
    return int64_t{!value.empty()};
  }
}

template<ColumnOutput O>
IRS_FORCE_INLINE auto OutputOf(const duckdb::string_t& value,
                               OutputArgs args = {}) noexcept {
  if constexpr (O == ColumnOutput::Values) {
    return value;
  } else if constexpr (O == ColumnOutput::CharLength) {
    return duckdb::Length<duckdb::string_t, int64_t>(value);
  } else {
    if constexpr (O == ColumnOutput::Substring) {
      if (value.GetSize() <= args.uncut) {
        return value;
      }
    }
    return OutputOf<O>(value.AsView(), args);
  }
}

template<ColumnOutput O>
using OutputValue = decltype(OutputOf<O>(duckdb::string_t{}));

class ScanColumn {
 public:
  constexpr ScanColumn() = default;
  constexpr explicit ScanColumn(ColumnOutput output, uint32_t skip = 0,
                                uint32_t take = 0) noexcept
    : _args{.skip = skip, .take = take, .uncut = skip == 0 ? take : 0},
      _output{output} {}

  static std::optional<ScanColumn> Of(const duckdb::Expression& expr);

  ScanColumn ForBlock(const duckdb::BaseStatistics& stats) const noexcept {
    if (!Derived() || stats.GetType().id() == duckdb::LogicalTypeId::VALIDITY) {
      return {};
    }
    auto column = *this;
    if (_args.uncut != 0 && duckdb::StringStats::HasMaxStringLength(stats) &&
        duckdb::StringStats::MaxStringLength(stats) <= _args.uncut) {
      column._output = ColumnOutput::Values;
      return column;
    }
    column._args.ascii =
      stats.GetType().id() == duckdb::LogicalTypeId::VARCHAR &&
      ((_output == ColumnOutput::Substring && _args.take == 0) ||
       !duckdb::StringStats::CanContainUnicode(stats));
    if (column._args.ascii && _output == ColumnOutput::CharLength) {
      column._output = ColumnOutput::ByteLength;
    }
    return column;
  }

  ColumnOutput Output() const noexcept { return _output; }
  OutputArgs Args() const noexcept { return _args; }
  uint64_t TextBytes() const noexcept {
    switch (_output) {
      case ColumnOutput::CharLength:
        return std::numeric_limits<uint64_t>::max();
      case ColumnOutput::Substring:
        return (uint64_t{_args.skip} + _args.take) * (_args.ascii ? 1 : 4);
      default:
        return 0;
    }
  }
  bool Derived() const noexcept { return _output != ColumnOutput::Values; }
  bool Answers(const ScanColumn& input) const noexcept {
    return _output == input._output ||
           (input._output == ColumnOutput::NonZeroLength &&
            _output == ColumnOutput::ByteLength);
  }
  bool KeepsType() const noexcept {
    return !Derived() || _output == ColumnOutput::Substring;
  }
  duckdb::LogicalType Type(const duckdb::LogicalType& column) const {
    return KeepsType() ? column
                       : duckdb::LogicalType{duckdb::LogicalType::BIGINT};
  }

  template<typename From, typename To>
  void Derive(const duckdb::Vector& values, duckdb::idx_t count, From from,
              duckdb::Vector& out, To to) const {
    SDB_ASSERT(Derived());
    if (values.GetType().InternalType() != duckdb::PhysicalType::VARCHAR) {
      SDB_ASSERT(_output == ColumnOutput::NonZeroLength);
      duckdb::UnifiedVectorFormat format;
      values.ToUnifiedFormat(format);
      auto& validity = duckdb::FlatVector::ValidityMutable(out);
      for (duckdb::idx_t i = 0; i < count; ++i) {
        validity.Set(
          to(i), format.validity.RowIsValid(format.sel->get_index(from(i))));
      }
      return;
    }
    if (KeepsType() && &out != &values) {
      duckdb::StringVector::AddHeapReference(out, values);
    }
    Resolve(_output, [&]<ColumnOutput O>() IRS_FORCE_INLINE {
      if constexpr (O != ColumnOutput::Values) {
        Map(values, count, from, out, to,
            [args = _args](const duckdb::string_t& value)
              IRS_FORCE_INLINE { return OutputOf<O>(value, args); });
      }
    });
  }

  bool operator==(const ScanColumn&) const = default;

 private:
  template<typename From, typename To, typename F>
  static void Map(const duckdb::Vector& values, duckdb::idx_t count, From from,
                  duckdb::Vector& out, To to, F&& map) {
    using T = decltype(map(duckdb::string_t{}));
    auto* data = duckdb::FlatVector::GetDataMutable<T>(out);
    auto& validity = duckdb::FlatVector::ValidityMutable(out);
    if (values.GetVectorType() == duckdb::VectorType::FLAT_VECTOR &&
        duckdb::FlatVector::Validity(values).CannotHaveNull() &&
        validity.CannotHaveNull()) {
      const auto* strings =
        duckdb::FlatVector::GetData<duckdb::string_t>(values);
      for (duckdb::idx_t i = 0; i < count; ++i) {
        data[to(i)] = map(strings[from(i)]);
      }
      return;
    }
    duckdb::UnifiedVectorFormat format;
    values.ToUnifiedFormat(format);
    const auto* strings =
      duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(format);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto source = format.sel->get_index(from(i));
      if (format.validity.RowIsValid(source)) {
        data[to(i)] = map(strings[source]);
        validity.SetValid(to(i));
      } else {
        validity.SetInvalid(to(i));
      }
    }
  }

  OutputArgs _args;
  ColumnOutput _output = ColumnOutput::Values;
};

struct ScanFilter {
  static std::optional<ScanFilter> Of(const duckdb::Expression& expr);

  bool TestsEmptiness() const noexcept {
    return input.Output() == ColumnOutput::NonZeroLength;
  }

  ScanColumn input;
  std::unique_ptr<duckdb::TableFilter> filter;
  bool keeps_empty = false;
};

}  // namespace irs
