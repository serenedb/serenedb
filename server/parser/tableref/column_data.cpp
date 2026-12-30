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

ColumnDataRef::ColumnDataRef(
  optionally_owned_ptr<ColumnDataCollection> collection_p,
  std::vector<Identifier> expected_names)
  : TableRef(TableReferenceType::COLUMN_DATA),
    expected_names(std::move(expected_names)),
    collection(std::move(collection_p)) {}

std::string ColumnDataRef::ToString() const {
  return BaseToString(collection->ToString(), expected_names);
}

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
  auto expected_types = collection->Types();
  auto other_expected_types = other.collection->Types();
  if (expected_types.size() != other_expected_types.size()) {
    return false;
  }
  if (expected_names.size() != other.expected_names.size()) {
    return false;
  }
  D_ASSERT(expected_types.size() == expected_names.size());
  for (idx_t i = 0; i < expected_types.size(); i++) {
    auto& this_type = expected_types[i];
    auto& other_type = other_expected_types[i];

    auto& this_name = expected_names[i];
    auto& other_name = other.expected_names[i];

    if (this_type != other_type) {
      return false;
    }
    if (this_name != other_name) {
      return false;
    }
  }
  return ColumnDataCollection::ResultEquals(*collection, *other.collection);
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

std::unique_ptr<TableRef> ColumnDataRef::Copy() {
  auto copied_collection = CopyCollection(collection);
  auto result = std::make_unique<ColumnDataRef>(std::move(copied_collection),
                                                expected_names);
  CopyProperties(*result);
  return std::move(result);
}

}  // namespace duckdb
