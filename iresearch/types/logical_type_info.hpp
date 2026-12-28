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

class ParsedExpression;

struct DecimalTypeInfo : public LogicalTypeInfo {
  DecimalTypeInfo(uint8_t width_p, uint8_t scale_p);

  uint8_t width;
  uint8_t scale;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  DecimalTypeInfo();
};

struct StringTypeInfo : public LogicalTypeInfo {
  explicit StringTypeInfo(std::string collation_p);

  std::string collation;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  StringTypeInfo();
};

struct ListTypeInfo : public LogicalTypeInfo {
  explicit ListTypeInfo(LogicalType child_type_p);

  LogicalType child_type;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  ListTypeInfo();
};

struct StructTypeInfo : public LogicalTypeInfo {
  explicit StructTypeInfo(child_list_t<LogicalType> child_types_p);

  child_list_t<LogicalType> child_types;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(
    Deserializer& deserializer);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  StructTypeInfo();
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
  const EnumDictType& GetEnumDictType() const;
  const Vector& GetValuesInsertOrder() const;
  const idx_t& GetDictSize() const;
  static PhysicalType DictType(idx_t size);

  static LogicalType CreateType(const Vector& ordered_data, idx_t size);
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
  EnumDictType dict_type;
  idx_t dict_size;
};

struct ArrayTypeInfo : public LogicalTypeInfo {
  LogicalType child_type;
  uint32_t size;
  explicit ArrayTypeInfo(LogicalType child_type_p, uint32_t size_p);

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& reader);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
};

struct AnyTypeInfo : public LogicalTypeInfo {
  AnyTypeInfo(LogicalType target_type, idx_t cast_score);

  LogicalType target_type;
  idx_t cast_score;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  AnyTypeInfo();
};

struct IntegerLiteralTypeInfo : public LogicalTypeInfo {
  explicit IntegerLiteralTypeInfo(Value constant_value);

  Value constant_value;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  IntegerLiteralTypeInfo();
};

struct TemplateTypeInfo : public LogicalTypeInfo {
  explicit TemplateTypeInfo(std::string name_p);

  // The name of the template, e.g. `T`, or `KEY_TYPE`. Used to distinguish
  // between different template types within the same function. The binder tries
  // to resolve all templates with the same name to the same concrete type.
  std::string template_name;

 public:
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
  TemplateTypeInfo();
};

struct GeoTypeInfo : public LogicalTypeInfo {
 public:
  GeoTypeInfo();

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

  // The Coordinate Reference System associated with this geometry type
  CoordinateReferenceSystem crs;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;
};

struct UnboundTypeInfo : public LogicalTypeInfo {
  explicit UnboundTypeInfo(std::unique_ptr<ParsedExpression> expr_p);

  std::unique_ptr<ParsedExpression> expr;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<LogicalTypeInfo> Deserialize(Deserializer& source);
  std::unique_ptr<LogicalTypeInfo> Copy() const override;

 protected:
  bool EqualsInternal(const LogicalTypeInfo* other_p) const override;

 private:
  UnboundTypeInfo();
};

}  // namespace duckdb
