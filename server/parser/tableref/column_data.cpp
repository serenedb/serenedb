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

#include "server/parser/tableref/column_data.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {

void ColumnDataRef::VerifyCollection(const Deserializer& deserializer) const {
  deserializer.RequirePart("collection", collection);
  if (expected_names.size() > collection->ColumnCount()) {
    deserializer.ThrowInvalid("A collection has more names than columns");
  }
}

bool ColumnDataRef::Equals(const TableRef& other_p) const {
  if (!TableRef::Equals(other_p)) {
    return false;
  }
  auto& other = downCast<ColumnDataRef>(other_p);
  return expected_names == other.expected_names &&
         collection->Types() == other.collection->Types() &&
         ColumnDataCollection::ResultEquals(*collection, *other.collection);
}

optionally_owned_ptr<ColumnDataCollection> CopyCollection(
  const optionally_owned_ptr<ColumnDataCollection>& collection) {
  if (const auto& shared = collection.get_owned_shared()) {
    return shared;
  }
  if (!collection.is_owned()) {
    return collection.get_mutable();
  }
  auto copy = std::make_unique<ColumnDataCollection>(
    collection.get_mutable()->GetAllocator(), collection->Types());
  copy->Append(*collection);
  return copy;
}

std::unique_ptr<TableRef> ColumnDataRef::Copy() const {
  auto result = std::make_unique<ColumnDataRef>(CopyCollection(collection),
                                                expected_names);
  result->CopyBase(*this);
  return result;
}

}  // namespace duckdb
