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

#include <array>
#include <cstdint>
#include <memory>
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/formats/arrow/datetime_type.hpp"
#include "server/formats/arrow/type_info_type.hpp"
#include "server/formats/arrow/variable_size_type.hpp"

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
  template<typename T>
  bool AllowsDownCast() const {
    return type == T::TYPE;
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

struct ArrowUnionInfo final : public ArrowStructInfo {
 public:
  static constexpr uint8_t NO_MEMBER = 0xFF;
  static constexpr size_t TYPE_IDS = 128;

  using MemberIds = std::array<uint8_t, TYPE_IDS>;

  ArrowUnionInfo(std::vector<std::shared_ptr<ArrowType>> children,
                 const MemberIds& members, bool is_dense);

  bool IsDense() const { return is_dense; }
  uint8_t MemberOf(int8_t type_id) const {
    return type_id < 0 ? NO_MEMBER : members[static_cast<size_t>(type_id)];
  }

 private:
  MemberIds members;
  bool is_dense;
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
