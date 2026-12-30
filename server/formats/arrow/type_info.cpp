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

#include "server/formats/arrow/type_info.hpp"

#include "server/formats/arrow/table_schema.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// ArrowTypeInfo
//===--------------------------------------------------------------------===//

ArrowTypeInfo::ArrowTypeInfo(ArrowTypeInfoType type) : type(type) {}

ArrowTypeInfo::~ArrowTypeInfo() = default;

//===--------------------------------------------------------------------===//
// ArrowStructInfo
//===--------------------------------------------------------------------===//

ArrowStructInfo::ArrowStructInfo(
  std::vector<std::shared_ptr<ArrowType>> children)
  : ArrowTypeInfo(ArrowTypeInfoType::STRUCT), children(std::move(children)) {}

idx_t ArrowStructInfo::ChildCount() const { return children.size(); }

ArrowStructInfo::~ArrowStructInfo() = default;

const ArrowType& ArrowStructInfo::GetChild(idx_t index) const {
  D_ASSERT(index < children.size());
  return *children[index];
}

//===--------------------------------------------------------------------===//
// ArrowUnionInfo
//===--------------------------------------------------------------------===//

ArrowUnionInfo::ArrowUnionInfo(std::vector<std::shared_ptr<ArrowType>> children,
                               const MemberIds& members, bool is_dense)
  : ArrowStructInfo(std::move(children)),
    members(members),
    is_dense(is_dense) {}

//===--------------------------------------------------------------------===//
// ArrowDateTimeInfo
//===--------------------------------------------------------------------===//

ArrowDateTimeInfo::ArrowDateTimeInfo(ArrowDateTimeType size)
  : ArrowTypeInfo(ArrowTypeInfoType::DATE_TIME), size_type(size) {}

ArrowDateTimeInfo::~ArrowDateTimeInfo() = default;

ArrowDateTimeType ArrowDateTimeInfo::GetDateTimeType() const {
  return size_type;
}

//===--------------------------------------------------------------------===//
// ArrowDecimalInfo
//===--------------------------------------------------------------------===//

ArrowDecimalInfo::ArrowDecimalInfo(DecimalBitWidth bit_width)
  : ArrowTypeInfo(ArrowTypeInfoType::DECIMAL), bit_width(bit_width) {}

ArrowDecimalInfo::~ArrowDecimalInfo() = default;

DecimalBitWidth ArrowDecimalInfo::GetBitWidth() const { return bit_width; }

//===--------------------------------------------------------------------===//
// ArrowStringInfo
//===--------------------------------------------------------------------===//

ArrowStringInfo::ArrowStringInfo(ArrowVariableSizeType size)
  : ArrowTypeInfo(ArrowTypeInfoType::STRING), size_type(size), fixed_size(0) {
  D_ASSERT(size != ArrowVariableSizeType::FIXED_SIZE);
}

ArrowStringInfo::~ArrowStringInfo() = default;

ArrowStringInfo::ArrowStringInfo(idx_t fixed_size)
  : ArrowTypeInfo(ArrowTypeInfoType::STRING),
    size_type(ArrowVariableSizeType::FIXED_SIZE),
    fixed_size(fixed_size) {}

ArrowVariableSizeType ArrowStringInfo::GetSizeType() const { return size_type; }

idx_t ArrowStringInfo::FixedSize() const {
  D_ASSERT(size_type == ArrowVariableSizeType::FIXED_SIZE);
  return fixed_size;
}

//===--------------------------------------------------------------------===//
// ArrowListInfo
//===--------------------------------------------------------------------===//

ArrowListInfo::ArrowListInfo(std::shared_ptr<ArrowType> child,
                             ArrowVariableSizeType size)
  : ArrowTypeInfo(ArrowTypeInfoType::LIST),
    size_type(size),
    child(std::move(child)) {}

ArrowListInfo::~ArrowListInfo() = default;

std::unique_ptr<ArrowListInfo> ArrowListInfo::ListView(
  std::shared_ptr<ArrowType> child, ArrowVariableSizeType size) {
  D_ASSERT(size == ArrowVariableSizeType::SUPER_SIZE ||
           size == ArrowVariableSizeType::NORMAL);
  auto list_info =
    std::unique_ptr<ArrowListInfo>(new ArrowListInfo(std::move(child), size));
  list_info->is_view = true;
  return list_info;
}

std::unique_ptr<ArrowListInfo> ArrowListInfo::List(
  std::shared_ptr<ArrowType> child, ArrowVariableSizeType size) {
  D_ASSERT(size == ArrowVariableSizeType::SUPER_SIZE ||
           size == ArrowVariableSizeType::NORMAL);
  return std::unique_ptr<ArrowListInfo>(
    new ArrowListInfo(std::move(child), size));
}

ArrowVariableSizeType ArrowListInfo::GetSizeType() const { return size_type; }

bool ArrowListInfo::IsView() const { return is_view; }

ArrowType& ArrowListInfo::GetChild() const { return *child; }

//===--------------------------------------------------------------------===//
// ArrowArrayInfo
//===--------------------------------------------------------------------===//

ArrowArrayInfo::ArrowArrayInfo(std::shared_ptr<ArrowType> child,
                               idx_t fixed_size)
  : ArrowTypeInfo(ArrowTypeInfoType::ARRAY),
    child(std::move(child)),
    fixed_size(fixed_size) {
  D_ASSERT(fixed_size > 0);
}

ArrowArrayInfo::~ArrowArrayInfo() = default;

idx_t ArrowArrayInfo::FixedSize() const { return fixed_size; }

ArrowType& ArrowArrayInfo::GetChild() const { return *child; }

}  // namespace duckdb
