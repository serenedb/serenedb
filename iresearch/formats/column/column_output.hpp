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
#include <array>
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
#include <memory>
#include <string_view>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/dispatch.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

enum class ColumnOutput : uint8_t {
  Invalid,
  Values,
  OctetLength,
  Utf8Length,
  Substring,
  Emptiness,
  FilterOnly,
};

inline constexpr std::array kScanOutputs{
  ColumnOutput::Values,    ColumnOutput::OctetLength, ColumnOutput::Utf8Length,
  ColumnOutput::Substring, ColumnOutput::Emptiness,   ColumnOutput::FilterOnly};

template<>
struct AxisFor<ColumnOutput> {
  using Type = ArrayAxis<kScanOutputs>;
};

inline constexpr std::array kScannedColumns{
  ColumnOutput::Values, ColumnOutput::OctetLength, ColumnOutput::Utf8Length,
  ColumnOutput::Substring, ColumnOutput::Emptiness};

using ScannedAxis = ArrayAxis<kScannedColumns>;

inline constexpr std::array kMeasuredColumns{
  ColumnOutput::OctetLength, ColumnOutput::Utf8Length, ColumnOutput::Emptiness};

using MeasuredAxis = ArrayAxis<kMeasuredColumns>;

struct OutputArgs {
  uint32_t skip = 0;
  uint32_t take = 0;

  bool operator==(const OutputArgs&) const noexcept = default;
};

template<ColumnOutput O>
struct Output;

template<>
struct Output<ColumnOutput::OctetLength> {
  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return static_cast<int64_t>(value.GetSize());
  }
};

template<>
struct Output<ColumnOutput::Utf8Length> {
  IRS_FORCE_INLINE static int64_t Of(std::string_view value) noexcept {
    return static_cast<int64_t>(
      duckdb::Utf8CharacterCount(value.data(), value.size()));
  }

  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return Of(value.AsView());
  }
};

template<>
struct Output<ColumnOutput::Emptiness> {
  IRS_FORCE_INLINE static int64_t Of(duckdb::string_t value) noexcept {
    return value.GetSize() != 0;
  }
};

template<>
struct Output<ColumnOutput::Substring> {
  static std::string_view Of(std::string_view value, OutputArgs args,
                             bool ascii) noexcept {
    return ascii ? value.substr(std::min<size_t>(args.skip, value.size()),
                                args.take)
                 : duckdb::SubstringCodePoints(value, args.skip, args.take);
  }

  IRS_FORCE_INLINE static duckdb::string_t Of(duckdb::string_t value,
                                              OutputArgs args,
                                              bool ascii) noexcept {
    return duckdb::string_t{Of(value.AsView(), args, ascii)};
  }
};

using Slices = Output<ColumnOutput::Substring>;

class ScanColumn {
 public:
  ScanColumn() = default;
  ScanColumn(ColumnOutput output, duckdb::LogicalType type,
             OutputArgs args = {})
    : _type{std::move(type)}, _args{args}, _output{output} {}

  static ScanColumn Values(duckdb::LogicalType type = {}) {
    return {ColumnOutput::Values, std::move(type)};
  }

  static ScanColumn FilterOnly() { return {ColumnOutput::FilterOnly, {}}; }

  static ScanColumn Of(const duckdb::Expression& expr);

  static constexpr bool IsLength(ColumnOutput output) noexcept {
    return output == ColumnOutput::OctetLength ||
           output == ColumnOutput::Utf8Length;
  }

  static constexpr bool IsDerived(ColumnOutput output) noexcept {
    return IsLength(output) || output == ColumnOutput::Substring ||
           output == ColumnOutput::Emptiness;
  }

  static constexpr bool Provides(ColumnOutput produced,
                                 ColumnOutput read) noexcept {
    return produced == read ||
           (read == ColumnOutput::Emptiness && IsLength(produced));
  }

  static constexpr ColumnOutput ForSegment(ColumnOutput output,
                                           bool ascii) noexcept {
    return output == ColumnOutput::Utf8Length && ascii
             ? ColumnOutput::OctetLength
             : output;
  }

  ColumnOutput Output() const noexcept { return _output; }
  const duckdb::LogicalType& Type() const noexcept { return _type; }
  OutputArgs Args() const noexcept { return _args; }
  bool Derived() const noexcept { return IsDerived(_output); }

  template<typename From, typename To>
  void Apply(const duckdb::Vector& values, duckdb::idx_t count, From from,
             To to, duckdb::Vector& out, bool ascii) const {
    SDB_ASSERT(IsDerived(_output));
    irs::Resolve<ScannedAxis>(
      ForSegment(_output, ascii), [&]<ColumnOutput O>() IRS_FORCE_INLINE {
        if constexpr (O == ColumnOutput::Substring) {
          duckdb::StringVector::AddHeapReference(out, values);
          Map<duckdb::string_t>(
            values, count, from, to, out,
            [args = _args, ascii](duckdb::string_t value)
              IRS_FORCE_INLINE { return Slices::Of(value, args, ascii); });
        } else if constexpr (IsDerived(O)) {
          Map<int64_t>(values, count, from, to, out,
                       [](duckdb::string_t value) IRS_FORCE_INLINE {
                         return irs::Output<O>::Of(value);
                       });
        }
      });
  }

  void Copy(const duckdb::Vector& source, duckdb::idx_t from,
            duckdb::idx_t count, duckdb::Vector& out, duckdb::idx_t at) const {
    if (!Derived()) {
      out.Copy(source, *duckdb::FlatVector::IncrementalSelectionVector(),
               from + count, from, at, count);
      return;
    }
    Apply(
      source, count, [from](duckdb::idx_t i) { return from + i; },
      [at](duckdb::idx_t i) { return at + i; }, out, false);
  }

  bool operator==(const ScanColumn&) const = default;

 private:
  template<typename T, typename From, typename To, typename F>
  static void Map(const duckdb::Vector& values, duckdb::idx_t count, From from,
                  To to, duckdb::Vector& out, F&& map) {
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
      const auto at = format.sel->get_index(from(i));
      const auto row = to(i);
      if (format.validity.RowIsValid(at)) {
        data[row] = map(strings[at]);
        validity.SetValid(row);
      } else {
        validity.SetInvalid(row);
      }
    }
  }

  duckdb::LogicalType _type;
  OutputArgs _args;
  ColumnOutput _output = ColumnOutput::Invalid;
};

template<typename A = AxisOf<ColumnOutput>, typename F>
IRS_FORCE_INLINE decltype(auto) ResolveFor(ColumnOutput output, bool ascii,
                                           F&& f) {
  return Resolve<A>(ScanColumn::ForSegment(output, ascii), std::forward<F>(f));
}

template<ColumnOutput O>
IRS_FORCE_INLINE auto Derive(duckdb::string_t value, OutputArgs args,
                             bool ascii) noexcept {
  if constexpr (O == ColumnOutput::Substring) {
    return Slices::Of(value, args, ascii);
  } else if constexpr (ScanColumn::IsDerived(O)) {
    return Output<O>::Of(value);
  } else {
    return value;
  }
}

struct ScanFilter {
  static ScanFilter Of(const duckdb::Expression& expr);

  ScanColumn input;
  std::unique_ptr<duckdb::TableFilter> filter;
};

}  // namespace irs
