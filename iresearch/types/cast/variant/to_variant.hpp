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

#include "iresearch/types/cast/variant/json_to_variant.hpp"
#include "iresearch/types/cast/variant/nested_to_variant.hpp"
#include "iresearch/types/cast/variant/primitive_to_variant.hpp"
#include "iresearch/types/cast/variant/union_to_variant.hpp"
#include "iresearch/types/cast/variant/variant_to_variant.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace duckdb::variant {

//! * @param source The Vector of arbitrary type to process
//! * @param result The result Vector to write the variant data to
//! * @param count The amount of values we're converting
//! * @param selvec The selection vector from i (< count) to the index in the
//! result Vector
//! * @param values_index_selvec The selection vector from i (< count) to the
//! index in the children.values_index selvec, to populate the parent's children
//! * @param is_root Whether we are writing to the root of the Variant, or a
//! child value (in an OBJECT/ARRAY)
template<bool WRITE_DATA, bool IGNORE_NULLS>
bool ConvertToVariant(ToVariantSourceData& source,
                      ToVariantGlobalResultData& result, idx_t count,
                      optional_ptr<const SelectionVector> selvec,
                      optional_ptr<const SelectionVector> values_index_selvec,
                      const bool is_root) {
  auto& type = source.vec.GetType();
  const auto convert = [&](auto&& function, auto&&... args) {
    return function(source, result, count, selvec, values_index_selvec, is_root,
                    args...);
  };
  switch (type.id()) {
    case LogicalTypeId::MAP:
    case LogicalTypeId::LIST: {
      const auto entries = source.source_format.GetData<list_entry_t>();
      return ConvertElementsToVariant<WRITE_DATA, IGNORE_NULLS>(
        source, result, count, selvec, values_index_selvec, is_root,
        ListVector::GetChildMutable(source.vec),
        [&](idx_t row) { return entries[row]; });
    }
    case LogicalTypeId::ARRAY:
      return ConvertElementsToVariant<WRITE_DATA, IGNORE_NULLS>(
        source, result, count, selvec, values_index_selvec, is_root,
        ArrayVector::GetChildMutable(source.vec),
        [size = ArrayType::GetSize(type)](idx_t row) {
          return list_entry_t{row * size, size};
        });
    case LogicalTypeId::STRUCT:
      return convert(ConvertFieldsToVariant<WRITE_DATA, IGNORE_NULLS, true>);
    case LogicalTypeId::TUPLE:
      return convert(ConvertFieldsToVariant<WRITE_DATA, IGNORE_NULLS, false>);
    case LogicalTypeId::UNION:
      return convert(ConvertUnionToVariant<WRITE_DATA, IGNORE_NULLS>);
    case LogicalTypeId::VARIANT:
      return convert(ConvertVariantToVariant<WRITE_DATA, IGNORE_NULLS>);
    default:
      return type.IsJSONType()
               ? convert(ConvertJSONToVariant<WRITE_DATA, IGNORE_NULLS>)
               : convert(ConvertPrimitiveToVariant<WRITE_DATA, IGNORE_NULLS>);
  }
}

}  // namespace duckdb::variant
