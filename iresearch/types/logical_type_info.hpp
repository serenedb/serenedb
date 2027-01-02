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

#include <vector>

#include "iresearch/types/extension_type_info.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

struct DecimalTypeInfo : public LogicalTypeInfo {
  DecimalTypeInfo(uint8_t width_p, uint8_t scale_p);

  uint8_t width;
  uint8_t scale;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<DecimalTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  DecimalTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::DECIMAL_TYPE_INFO) {}
};

struct StringTypeInfo : public LogicalTypeInfo {
  explicit StringTypeInfo(std::string collation_p)
    : LogicalTypeInfo(LogicalTypeInfoType::STRING_TYPE_INFO),
      collation(std::move(collation_p)) {}

  std::string collation;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<StringTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  StringTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::STRING_TYPE_INFO) {}
};

struct ListTypeInfo : public LogicalTypeInfo {
  explicit ListTypeInfo(LogicalType child_type_p)
    : LogicalTypeInfo(LogicalTypeInfoType::LIST_TYPE_INFO),
      child_type(std::move(child_type_p)) {}

  LogicalType child_type;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<ListTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  ListTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::LIST_TYPE_INFO) {}
};

struct StructTypeInfo : public LogicalTypeInfo {
  explicit StructTypeInfo(child_list_t<LogicalType> child_types_p)
    : LogicalTypeInfo(LogicalTypeInfoType::STRUCT_TYPE_INFO),
      child_types(std::move(child_types_p)) {}

  child_list_t<LogicalType> child_types;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(
    Deserializer& deserializer);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<StructTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  StructTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::STRUCT_TYPE_INFO) {}
};

// If this type is primarily stored in the catalog or not. Enums from
// Pandas/Factors are not in the catalog.
enum EnumDictType : uint8_t {
  INVALID = 0,
  VECTOR_DICT = 1,
};

struct EnumTypeInfo : public LogicalTypeInfo {
  explicit EnumTypeInfo(const Vector& values_insert_order_p, idx_t dict_size_p);
  EnumTypeInfo(const EnumTypeInfo&) = delete;
  EnumTypeInfo& operator=(const EnumTypeInfo&) = delete;

 public:
  const EnumDictType& GetEnumDictType() const { return dict_type; }
  const Vector& GetValuesInsertOrder() const { return values_insert_order; }
  const idx_t& GetDictSize() const { return dict_size; }
  //! Whether both have the same labels at the same positions
  bool HasLabelsOf(const EnumTypeInfo& other) const;
  uint32_t GetLayout() const { return layout; }
  void SetLayout(uint32_t layout_p) { layout = layout_p; }
  static PhysicalType DictType(idx_t size);

  static LogicalType CreateType(const Vector& ordered_data, idx_t size) {
    return LogicalType(LogicalTypeId::ENUM, CreateTypeInfo(ordered_data, size));
  }
  static std::unique_ptr<LogicalTypeInfo> CreateTypeInfo(
    const Vector& ordered_data, idx_t size);

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  // Equalities are only used in enums with different catalog entries
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

  Vector values_insert_order;

 private:
  EnumDictType dict_type{EnumDictType::VECTOR_DICT};
  uint32_t layout = 0;
  idx_t dict_size;
};

struct ArrayTypeInfo : public LogicalTypeInfo {
  LogicalType child_type;
  uint32_t size;
  explicit ArrayTypeInfo(LogicalType child_type_p, uint32_t size_p)
    : LogicalTypeInfo(LogicalTypeInfoType::ARRAY_TYPE_INFO),
      child_type(std::move(child_type_p)),
      size(size_p) {}

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& reader);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<ArrayTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
};

struct AnyTypeInfo : public LogicalTypeInfo {
  AnyTypeInfo(LogicalType target_type_p, idx_t cast_score_p)
    : LogicalTypeInfo(LogicalTypeInfoType::ANY_TYPE_INFO),
      target_type(std::move(target_type_p)),
      cast_score(cast_score_p) {}

  LogicalType target_type;
  idx_t cast_score;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<AnyTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  AnyTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::ANY_TYPE_INFO) {}
};

struct IntegerLiteralTypeInfo : public LogicalTypeInfo {
  explicit IntegerLiteralTypeInfo(Value constant_value);

  Value constant_value;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<IntegerLiteralTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  IntegerLiteralTypeInfo()
    : LogicalTypeInfo(LogicalTypeInfoType::INTEGER_LITERAL_TYPE_INFO) {}
};

struct TemplateTypeInfo : public LogicalTypeInfo {
  explicit TemplateTypeInfo(std::string name_p)
    : LogicalTypeInfo(LogicalTypeInfoType::TEMPLATE_TYPE_INFO),
      template_name(std::move(name_p)) {}

  // The name of the template, e.g. `T`, or `KEY_TYPE`. Used to distinguish
  // between different template types within the same function. The binder tries
  // to resolve all templates with the same name to the same concrete type.
  std::string template_name;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<TemplateTypeInfo>(*this);
  }

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
  TemplateTypeInfo()
    : LogicalTypeInfo(LogicalTypeInfoType::TEMPLATE_TYPE_INFO) {}
};

struct GeoTypeInfo : public LogicalTypeInfo {
 public:
  GeoTypeInfo() : LogicalTypeInfo(LogicalTypeInfoType::GEO_TYPE_INFO) {}

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override {
    return std::make_unique<GeoTypeInfo>(*this);
  }

  static constexpr uint8_t ANY_SHAPE = 0xff;

  // The Coordinate Reference System associated with this geometry type
  CoordinateReferenceSystem crs;
  uint8_t shape = ANY_SHAPE;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
};

}  // namespace duckdb
