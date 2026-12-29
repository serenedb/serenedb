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

#include "iresearch/types/cast/bound_data.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/vector_helpers.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

//! Renders an unnamed TUPLE as "(value, ...)" - a single-element tuple gets a
//! trailing comma "(x,)" so it round-trips
static bool TupleToVarcharCast(Vector& source, Vector& result, idx_t count,
                               CastParameters& parameters) {
  // first cast all child elements to varchar
  auto& cast_data = downCast<StructBoundCastData>(*parameters.cast_data);
  Vector varchar_tuple(cast_data.target, count);
  FlatVector::SetSize(varchar_tuple, count);
  StructBoundCastData::StructToStructCast(source, varchar_tuple, count,
                                          parameters);

  auto& children = StructVector::GetEntries(varchar_tuple);
  auto source_validity = varchar_tuple.Validity();
  std::vector<VectorIterator<string_t>> child_iterators;
  child_iterators.reserve(children.size());
  for (auto& child : children) {
    child_iterators.emplace_back(child.Values<string_t>());
  }
  static constexpr idx_t SEP_LENGTH = 2;
  static constexpr idx_t NULL_LENGTH = 4;
  auto value_needs_quotes =
    std::make_unique_for_overwrite<bool[]>(children.size());
  auto& child_texts = cast_data.child_texts;

  auto result_data = FlatVector::Writer<string_t>(result, count);
  for (idx_t r = 0; r < count; r++) {
    if (!source_validity.IsValid(r)) {
      result_data.WriteNull();
      continue;
    }

    //! Calculate the total length of the row
    idx_t string_length = 2;  // ()
    for (idx_t c = 0; c < children.size(); c++) {
      if (c > 0) {
        string_length += SEP_LENGTH;
      }
      auto child_entry = child_iterators[c][r];
      if (child_entry.IsValid()) {
        //! Skip the `\`, not a special character outside quotes
        string_length +=
          child_texts[c].length(child_entry.GetValue(), value_needs_quotes[c]);
      } else {
        string_length += NULL_LENGTH;
      }
    }
    // a single-element tuple needs a trailing comma to round-trip: "(x,)"
    if (children.size() == 1) {
      string_length++;
    }

    auto& result_str = result_data.WriteEmptyString(string_length);
    auto dataptr = result_str.GetDataWriteable();

    //! Serialize the tuple to the string
    idx_t offset = 0;
    dataptr[offset++] = '(';
    for (idx_t c = 0; c < children.size(); c++) {
      if (c > 0) {
        memcpy(dataptr + offset, ", ", SEP_LENGTH);
        offset += SEP_LENGTH;
      }
      auto write_string_func = child_texts[c].write;
      auto child_entry = child_iterators[c][r];
      if (child_entry.IsValid()) {
        //! Skip the `\`, not a special character outside quotes
        offset += write_string_func(dataptr + offset, child_entry.GetValue(),
                                    value_needs_quotes[c]);
      } else {
        memcpy(dataptr + offset, "NULL", NULL_LENGTH);
        offset += NULL_LENGTH;
      }
    }
    if (children.size() == 1) {
      dataptr[offset++] = ',';
    }
    dataptr[offset++] = ')';
    result_str.Finalize();
  }
  return true;
}

BoundCastInfo DefaultCasts::TupleCastSwitch(BindCastInput& input,
                                            const LogicalType& source,
                                            const LogicalType& target) {
  // a TUPLE is an unnamed struct - all casts are positional, and share the
  // physical struct cast operators
  switch (target.id()) {
    case LogicalTypeId::TUPLE:
    case LogicalTypeId::STRUCT:
      return BoundCastInfo(
        StructBoundCastData::StructToStructCast,
        StructBoundCastData::BindStructToStructCast(input, source, target),
        StructBoundCastData::InitStructCastLocalState);
    case LogicalTypeId::VARCHAR: {
      // bind a cast in which we convert all child entries to VARCHAR entries
      auto& tuple_children = StructType::GetChildTypes(source);
      child_list_t<LogicalType> varchar_children;
      varchar_children.reserve(tuple_children.size());
      for (auto& child_entry : tuple_children) {
        varchar_children.emplace_back(child_entry.first, LogicalType::VARCHAR);
      }
      auto varchar_type = LogicalType::TUPLE(std::move(varchar_children));
      auto data = StructBoundCastData::BindStructToStructCast(input, source,
                                                              varchar_type);
      auto& tuple_data = downCast<StructBoundCastData>(*data);
      tuple_data.child_texts.reserve(tuple_children.size());
      for (auto& child_entry : tuple_children) {
        tuple_data.child_texts.push_back(
          VectorCastHelpers::BindChildText(input, child_entry.second));
      }
      NestedToVarcharCast::WrapChildCasts(input, tuple_children, tuple_data);
      return BoundCastInfo(TupleToVarcharCast, std::move(data),
                           StructBoundCastData::InitStructCastLocalState);
    }
    case LogicalTypeId::MAP:
      // a TUPLE is unnamed, so (unlike a named STRUCT) it cannot be cast to a
      // MAP
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATA_EXCEPTION),
        ERR_MSG("Type ", source.ToString(), " does not match with ",
                target.ToString(), ". Cannot cast unnamed STRUCTs to MAP"),
        CURSOR_POS(input.query_location));
    default:
      return TryVectorNullCast;
  }
}

}  // namespace duckdb
