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

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/serializer/binary_deserializer.hpp"
#include "iresearch/utils/serializer/memory_stream.hpp"

namespace duckdb {
namespace {

struct TypeToText {
  static string_t Operation(string_t input, StringHeap& heap) {
    MemoryStream stream(data_ptr_cast(input.GetDataWriteable()),
                        input.GetSize());
    BinaryDeserializer deserializer(stream);
    try {
      auto type = LogicalType::Deserialize(deserializer);
      return heap.AddString(type.ToString());
    } catch (const irs::SqlError& ex) {
      // TODO: Format better error here?
      return heap.AddString(ex.Message());
    }
  }
};

}  // namespace

BoundCastInfo DefaultCasts::TypeCastSwitch(BindCastInput& input,
                                           const LogicalType& source,
                                           const LogicalType& target) {
  // now switch on the result type
  if (target == LogicalType::VARCHAR) {
    // type to varchar
    return BoundCastInfo(&VectorCastHelpers::StringCast<string_t, TypeToText>);
  }
  return nullptr;
}

}  // namespace duckdb
