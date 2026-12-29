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

#include "server/formats/parquet/shredding.hpp"

#include <utility>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/planner/binder.hpp"

namespace duckdb {

class ClientContext;

ChildShreddingTypes::ChildShreddingTypes()
  : types(std::make_unique<
          irs::containers::FlatHashMap<std::string, ShreddingType>>()) {}

ChildShreddingTypes ChildShreddingTypes::Copy() const {
  ChildShreddingTypes result;
  for (const auto& type : *types) {
    result.types->emplace(type.first, type.second.Copy());
  }
  return result;
}

ShreddingType::ShreddingType() : set(false) {}

ShreddingType::ShreddingType(const LogicalType& type) : set(true), type(type) {}

ShreddingType ShreddingType::Copy() const {
  auto result = set ? ShreddingType(type) : ShreddingType();
  result.children = children.Copy();
  return result;
}

static ShreddingType ConvertShreddingTypeRecursive(const LogicalType& type) {
  if (type.id() == LogicalTypeId::VARIANT) {
    return ShreddingType(LogicalType(LogicalTypeId::ANY));
  }
  if (!type.IsNested()) {
    return ShreddingType(type);
  }

  switch (type.id()) {
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::LIST: {
      ShreddingType res(type);
      for (auto& entry : LogicalType::GetNamedChildTypes(type)) {
        res.AddChild(entry.first, ConvertShreddingTypeRecursive(entry.second));
      }
      return res;
    }
    default:
      break;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
    ERR_MSG(
      "VARIANT can only be shredded on LIST/STRUCT/ANY/non-nested type, not ",
      type.ToString()));
}

void ShreddingType::AddChild(const Identifier& name, ShreddingType&& child) {
  children.types->emplace(name, std::move(child));
}

optional_ptr<const ShreddingType> ShreddingType::GetChild(
  const Identifier& name) const {
  auto it = children.types->find(name.GetIdentifierName());
  if (it == children.types->end()) {
    return nullptr;
  }
  return it->second;
}

ShreddingType ShreddingType::GetShreddingTypes(const Value& val,
                                               ClientContext& context) {
  if (val.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
                    ERR_MSG("SHREDDING value should be of type VARCHAR, a "
                            "stringified type to use for the column"));
  }
  auto type_str = val.GetValue<std::string>();
  auto logical_type = Binder::CreateBinder(context)->GetNamedType(type_str);

  return ConvertShreddingTypeRecursive(logical_type);
}

}  // namespace duckdb
