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

#include "iresearch/types/hash.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/vector/string.hpp"

namespace duckdb {

template<typename T>
struct EnumTypeInfoTemplated : public EnumTypeInfo {
  explicit EnumTypeInfoTemplated(const Vector& values_insert_order_p,
                                 idx_t size_p)
    : EnumTypeInfo(values_insert_order_p, size_p) {
    D_ASSERT(values_insert_order_p.GetType().InternalType() ==
             PhysicalType::VARCHAR);

    UnifiedVectorFormat vdata;
    values_insert_order.ToUnifiedFormat(vdata);

    auto data = UnifiedVectorFormat::GetData<string_t>(vdata);
    auto positions = std::make_shared<string_map_t<T>>();
    positions->reserve(size_p);
    for (idx_t i = 0; i < size_p; i++) {
      auto idx = vdata.sel->get_index(i);
      if (!vdata.validity.RowIsValid(idx)) {
        throw InternalException(
          "Attempted to create ENUM type with NULL value");
      }
      labels_hash = CombineHash(Hash(labels_hash), Hash(data[idx]));
      if (!positions->try_emplace(data[idx], UnsafeNumericCast<T>(i)).second) {
        throw InvalidInputException(
          "Attempted to create ENUM type with duplicate value %s",
          data[idx].AsView());
      }
    }
    values = std::move(positions);
  }

  std::unique_ptr<LogicalTypeInfo> Share() const {
    return std::unique_ptr<LogicalTypeInfo>(new EnumTypeInfoTemplated(
      values_insert_order, GetDictSize(), labels_hash, values));
  }

  static std::unique_ptr<EnumTypeInfoTemplated> Deserialize(
    Deserializer& deserializer, uint32_t size) {
    Vector values_insert_order(LogicalType::VARCHAR, size);
    auto strings = FlatVector::ScatterWriter<string_t>(values_insert_order);

    idx_t read_count = 0;
    deserializer.ReadList(
      201, "values", [&](Deserializer::List& list, idx_t i) {
        if (i >= size) {
          deserializer.ThrowInvalid(
            absl::StrCat("Corrupted enum: string value index ", i,
                         " exceeds enum size ", size));
        }
        strings[i] = list.ReadElement<std::string>();
        read_count++;
      });
    if (read_count != size) {
      deserializer.ThrowInvalid(absl::StrCat(
        "Corrupted enum: expected ", size, " values, but found ", read_count));
    }
    return std::make_unique<EnumTypeInfoTemplated>(values_insert_order, size);
  }

  const string_map_t<T>& GetValues() const { return *values; }

  EnumTypeInfoTemplated(const EnumTypeInfoTemplated&) = delete;
  EnumTypeInfoTemplated& operator=(const EnumTypeInfoTemplated&) = delete;

 private:
  EnumTypeInfoTemplated(const Vector& values_insert_order_p, idx_t size_p,
                        hash_t labels_hash_p,
                        std::shared_ptr<const string_map_t<T>> values_p)
    : EnumTypeInfo(values_insert_order_p, size_p), values(std::move(values_p)) {
    labels_hash = labels_hash_p;
  }

  std::shared_ptr<const string_map_t<T>> values;
};

}  // namespace duckdb
