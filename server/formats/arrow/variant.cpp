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

#include "server/formats/arrow/variant.hpp"

#include <absl/algorithm/container.h>

#include <span>
#include <string_view>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/formats/parquet/variant_iterator.hpp"

namespace duckdb {

child_list_t<LogicalType> ArrowVariant::StorageFields() {
  return {{"metadata", LogicalType::BLOB}, {"value", LogicalType::BLOB}};
}

ArrowStorage ArrowVariant::StorageOf(const LogicalType& fields) {
  const std::span children = StructType::GetChildTypes(fields);
  for (size_t i = 0; i < children.size(); ++i) {
    const auto& [name, type] = children[i];
    if (name == "typed_value") {
      // TODO: support shredded variants -- the value has to be re-assembled
      // from typed_value (and, when both are present, merged with the
      // residual value field).
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("arrow.parquet.variant column with a 'typed_value' field (a "
                "shredded variant) is not supported yet"));
    }
    if ((name != "metadata" && name != "value") ||
        absl::c_any_of(children.first(i), [&](const auto& child) {
          return child.first == name;
        })) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("arrow.parquet.variant column has an "
                              "unexpected or duplicate field '",
                              name, "' (expected 'metadata' and 'value')"));
    }
    if (type.id() != LogicalTypeId::BLOB) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("arrow.parquet.variant field '", name,
                              "' must be a binary type, got ",
                              type.ToString()));
    }
  }
  if (children.size() != 2) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("arrow.parquet.variant column must have a "
                            "'metadata' and a 'value' field, got ",
                            fields.ToString()));
  }
  return children[0].first == "value" ? ArrowStorage::VALUE_FIRST
                                      : ArrowStorage::PLAIN;
}

void ArrowVariant::ToStorage(const Vector& source, idx_t count,
                             Vector& storage) {
  ParquetVariantConversion::ToParquetVariant(source, count, storage);

  // The conversion makes a Variant null of an SQL NULL, but in Arrow the struct
  // is NULL
  auto& validity = FlatVector::ValidityMutable(storage);
  UnifiedVectorFormat format;
  source.ToUnifiedFormat(format);
  if (format.validity.CanHaveNull()) {
    for (idx_t row = 0; row < count; row++) {
      if (!format.validity.RowIsValid(format.sel->get_index(row))) {
        validity.SetInvalid(row);
      }
    }
  }
  if (validity.CheckAllValid(count)) {
    return;
  }

  // `metadata` can't be NULL, so the parts of a NULL are the shortest valid
  // ones: metadata without names and a Variant null
  constexpr std::string_view kNull[] = {{"\x01\x00\x00", 3}, {"\x00", 1}};
  auto& fields = StructVector::GetEntries(storage);
  for (idx_t i = 0; i < fields.size(); i++) {
    const auto values = fields[i].Values<string_t>();
    Vector patched(LogicalType::BLOB, count);
    auto writer = FlatVector::Writer<string_t>(patched, count);
    for (idx_t row = 0; row < count; row++) {
      writer.WriteStringRef(validity.RowIsValid(row) ? values[row].GetValue()
                                                     : string_t{kNull[i]});
    }
    StringVector::AddHeapReference(patched, fields[i]);
    fields[i].Reference(patched);
  }
}

void ArrowVariant::FromStorage(Vector& storage, ArrowStorage order, idx_t count,
                               Vector& result) {
  const auto rows = storage.Validity();
  const auto& fields = StructVector::GetEntries(storage);
  const bool value_first = order == ArrowStorage::VALUE_FIRST;
  const auto metadata = fields[value_first ? 1 : 0].Values<string_t>();
  const auto values = fields[value_first ? 0 : 1].Values<string_t>();

  // The metadata and the value one after the other are the binary form that
  // Parquet's decoder reads, a Variant null for a NULL
  Vector blob(LogicalType::BLOB, count);
  auto writer = FlatVector::Writer<string_t>(blob, count);
  for (idx_t row = 0; row < count; row++) {
    const auto names = metadata[row];
    const auto value = values[row];
    if (!rows.IsValid(row) || !names.IsValid() || !value.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto head = names.GetValue().AsView();
    const auto tail = value.GetValue().AsView();
    auto& target = writer.WriteEmptyString(head.size() + tail.size());
    auto* data = target.GetDataWriteable();
    head.copy(data, head.size());
    tail.copy(data + head.size(), tail.size());
    target.Finalize();
  }
  ParquetVariantConversion::ConvertBinary(blob, result, count);
}

}  // namespace duckdb
