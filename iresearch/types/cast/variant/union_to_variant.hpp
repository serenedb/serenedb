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

#include "iresearch/types/cast/variant/to_variant_fwd.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/union.hpp"

namespace duckdb::variant {

template<bool WRITE_DATA>
bool ConvertUnionToVariant(
  ToVariantSourceData& source, ToVariantGlobalResultData& result, idx_t count,
  optional_ptr<const SelectionVector> selvec,
  optional_ptr<const SelectionVector> values_index_selvec, const bool is_root) {
  const auto tags = UnionVector::GetTags(source.vec).Values<union_tag_t>();
  if (tags.CanHaveNull()) {
    auto values_offset_data = OffsetData::GetValues(result.offsets);
    auto blob_offset_data = OffsetData::GetBlob(result.offsets);
    for (idx_t i = 0; i < count; i++) {
      if (!tags[source.GetMappedIndex(i)].IsValid()) {
        const auto result_index = selvec ? selvec->get_index(i) : i;
        HandleVariantNull<WRITE_DATA>(result, result_index, values_offset_data,
                                      blob_offset_data[result_index],
                                      values_index_selvec, i, is_root);
      }
    }
  }

  SelectionVector positions(count);
  const auto member_count = UnionType::GetMemberCount(source.vec.GetType());
  for (idx_t member_index = 0; member_index < member_count; member_index++) {
    idx_t rows = 0;
    for (idx_t i = 0; i < count; i++) {
      const auto tag = tags[source.GetMappedIndex(i)];
      positions.AppendIf(rows, i,
                         tag.IsValid() && tag.GetValue() == member_index);
    }
    if (rows == 0) {
      continue;
    }
    const auto at_positions = [&](optional_ptr<const SelectionVector> sel) {
      return sel ? SelectionVector(sel->Slice(positions, rows))
                 : SelectionVector(positions);
    };
    const auto source_rows = at_positions(source.source_sel);
    const auto result_rows = at_positions(selvec);
    const auto values_index_rows = at_positions(values_index_selvec);
    ToVariantSourceData member(UnionVector::GetMember(source.vec, member_index),
                               source_rows);
    if (!ConvertToVariant<WRITE_DATA>(
          member, result, rows, result_rows,
          values_index_selvec ? &values_index_rows : nullptr, is_root)) {
      return false;
    }
  }
  return true;
}

}  // namespace duckdb::variant
