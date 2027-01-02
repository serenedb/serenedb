////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct NestedChildText {
  const ByteSet* quote_bytes = nullptr;
  bool is_string = false;
  CastTextForm form = CastTextForm::OTHER;
  int8_t extra_float_digits = 1;

  bool NeedsCast() const { return !is_string && form == CastTextForm::OTHER; }
};

struct NestedField {
  const Vector* values;
  NestedChildText text;
};

struct StructBoundCastData;

struct NestedToVarcharCast {
 public:
  static std::string QuotedText(std::string_view text);

  static NestedChildText BindChildText(BindCastInput& input,
                                       const LogicalType& type,
                                       const BoundCastInfo& cast);
  static void WrapChildCast(BindCastInput& input, const LogicalType& child_type,
                            BoundCastInfo& child_cast);
  static void WrapChildCasts(BindCastInput& input,
                             const child_list_t<LogicalType>& children,
                             StructBoundCastData& data);

  template<typename WRITE>
  static bool WriteRows(const Vector& source, Vector& result, idx_t count,
                        WRITE&& write) {
    const bool constant = source.GetVectorType() == VectorType::CONSTANT_VECTOR;
    write(constant ? std::min<idx_t>(count, 1) : count);
    if (constant) {
      result.SetVectorType(VectorType::CONSTANT_VECTOR);
    }
    return true;
  }

  static void WriteLists(const Vector& vector, const NestedChildText& child,
                         Vector& result, idx_t count);
  static void WriteMaps(const Vector& vector, const NestedChildText& key,
                        const NestedChildText& value, Vector& result,
                        idx_t count);
  static void WriteStructs(const Vector& vector,
                           std::span<const NestedField> fields,
                           std::span<const std::string> frame, Vector& result,
                           idx_t count);
};

}  // namespace duckdb
