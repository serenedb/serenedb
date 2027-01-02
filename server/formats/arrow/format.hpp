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

#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

namespace duckdb {

enum class ArrowFormatKind : uint8_t {
  Null,
  Bool,
  Int8,
  UInt8,
  Int16,
  UInt16,
  Int32,
  UInt32,
  Int64,
  UInt64,
  Half,
  Float,
  Double,
  Binary,
  LargeBinary,
  BinaryView,
  Utf8,
  LargeUtf8,
  Utf8View,
  FixedBinary,
  Decimal,
  Date,
  Time,
  Timestamp,
  Duration,
  Interval,
  List,
  LargeList,
  ListView,
  LargeListView,
  FixedList,
  Struct,
  Map,
  RunEnd,
  SparseUnion,
  DenseUnion,
};

struct ArrowFormat {
  static std::optional<ArrowFormat> Parse(std::string_view text);

  ArrowFormatKind kind;
  char unit = 0;
  int32_t size = 0;
  int32_t scale = 0;
  int32_t bits = 0;
  std::string_view zone;
  std::vector<int8_t> type_ids;
};

constexpr bool IsInteger(ArrowFormatKind kind) {
  return ArrowFormatKind::Int8 <= kind && kind <= ArrowFormatKind::UInt64;
}

constexpr bool IsList(ArrowFormatKind kind) {
  return ArrowFormatKind::List <= kind &&
         kind <= ArrowFormatKind::LargeListView;
}

constexpr bool IsUnion(ArrowFormatKind kind) {
  return kind == ArrowFormatKind::SparseUnion ||
         kind == ArrowFormatKind::DenseUnion;
}

constexpr bool IsUnsigned(ArrowFormatKind kind) {
  return kind == ArrowFormatKind::UInt8 || kind == ArrowFormatKind::UInt16 ||
         kind == ArrowFormatKind::UInt32 || kind == ArrowFormatKind::UInt64;
}

}  // namespace duckdb
