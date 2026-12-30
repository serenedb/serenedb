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

#include "fmt/compile.h"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"

namespace duckdb {
namespace {

struct PointerToText {
  static string_t Operation(uintptr_t input, StringHeap& heap) {
    char buffer[2 + 2 * sizeof(input)];
    const auto result =
      fmt::format_to_n(buffer, sizeof(buffer), FMT_COMPILE("0x{:x}"), input);
    return heap.AddString(buffer, result.size);
  }
};

}  // namespace

BoundCastInfo DefaultCasts::PointerCastSwitch(BindCastInput& input,
                                              const LogicalType& source,
                                              const LogicalType& target) {
  // now switch on the result type
  switch (target.id()) {
    case LogicalTypeId::VARCHAR:
      // pointer to varchar
      return BoundCastInfo(
        &VectorCastHelpers::StringCast<uintptr_t, PointerToText>);
    default:
      return nullptr;
  }
}

}  // namespace duckdb
