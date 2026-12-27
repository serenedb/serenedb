////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <vector>

#include "iresearch/common/types.hpp"
#include "iresearch/function/table/arrow/enum/arrow_datetime_type.hpp"
#include "iresearch/function/table/arrow/enum/arrow_type_info_type.hpp"
#include "iresearch/function/table/arrow/enum/arrow_variable_size_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"

namespace duckdb {

class ArrowType;

enum class ArrowArrayPhysicalType : uint8_t {
  DICTIONARY_ENCODED,
  RUN_END_ENCODED,
  DEFAULT,
};

struct ArrowTypeInfo {
 public:
  explicit ArrowTypeInfo() : type() {}

  explicit ArrowTypeInfo(ArrowTypeInfoType type);
  virtual ~ArrowTypeInfo();

  ArrowTypeInfoType type;

 public:
  template<typename TARGET>
  TARGET& Cast() {
    D_ASSERT(dynamic_cast<TARGET*>(this));
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast ArrowTypeInfo, type mismatch (expected: %s, got: %s)",
        magic_enum::enum_name(TARGET::TYPE), magic_enum::enum_name(type));
    }
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    D_ASSERT(dynamic_cast<const TARGET*>(this));
    if (type != TARGET::TYPE) {
      throw InternalException(
        "Failed to cast ArrowTypeInfo, type mismatch (expected: %s, got: %s)",
        magic_enum::enum_name(TARGET::TYPE), magic_enum::enum_name(type));
    }
    return reinterpret_cast<const TARGET&>(*this);
  }
};

struct ArrowStructInfo : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::STRUCT;

 public:
  explicit ArrowStructInfo(std::vector<std::shared_ptr<ArrowType>> children);
  ~ArrowStructInfo() override;

 public:
  idx_t ChildCount() const;
  const ArrowType& GetChild(idx_t index) const;

 private:
  std::vector<std::shared_ptr<ArrowType>> children;
};

struct ArrowDateTimeInfo : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::DATE_TIME;

 public:
  explicit ArrowDateTimeInfo(ArrowDateTimeType size);
  ~ArrowDateTimeInfo() override;

 public:
  ArrowDateTimeType GetDateTimeType() const;

 private:
  ArrowDateTimeType size_type;
};

enum class DecimalBitWidth : uint8_t {
  DECIMAL_32,
  DECIMAL_64,
  DECIMAL_128,
  DECIMAL_256,
};

struct ArrowDecimalInfo final : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::DECIMAL;

 public:
  explicit ArrowDecimalInfo(DecimalBitWidth bit_width);
  ~ArrowDecimalInfo() override;

 public:
  DecimalBitWidth GetBitWidth() const;

 private:
  DecimalBitWidth bit_width;
};

struct ArrowStringInfo : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::STRING;

 public:
  explicit ArrowStringInfo(ArrowVariableSizeType size);
  explicit ArrowStringInfo(idx_t fixed_size);
  ~ArrowStringInfo() override;

 public:
  ArrowVariableSizeType GetSizeType() const;
  idx_t FixedSize() const;

 private:
  ArrowVariableSizeType size_type;
  idx_t fixed_size;
};

struct ArrowListInfo : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::LIST;

 public:
  static std::unique_ptr<ArrowListInfo> ListView(
    std::shared_ptr<ArrowType> child, ArrowVariableSizeType size);
  static std::unique_ptr<ArrowListInfo> List(std::shared_ptr<ArrowType> child,
                                             ArrowVariableSizeType size);
  ~ArrowListInfo() override;

 public:
  ArrowVariableSizeType GetSizeType() const;
  bool IsView() const;
  ArrowType& GetChild() const;

 private:
  explicit ArrowListInfo(std::shared_ptr<ArrowType> child,
                         ArrowVariableSizeType size);

 private:
  ArrowVariableSizeType size_type;
  bool is_view = false;
  std::shared_ptr<ArrowType> child;
};

struct ArrowArrayInfo : public ArrowTypeInfo {
 public:
  static constexpr const ArrowTypeInfoType TYPE = ArrowTypeInfoType::ARRAY;

 public:
  explicit ArrowArrayInfo(std::shared_ptr<ArrowType> child, idx_t fixed_size);
  ~ArrowArrayInfo() override;

 public:
  idx_t FixedSize() const;
  ArrowType& GetChild() const;

 private:
  std::shared_ptr<ArrowType> child;
  idx_t fixed_size;
};

}  // namespace duckdb
