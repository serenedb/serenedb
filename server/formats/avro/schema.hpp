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

#include <limits>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "server/formats/multi_file/data.hpp"

namespace duckdb {

enum class AvroKind : uint8_t {
  NULL_TYPE,
  BOOLEAN,
  INT,
  LONG,
  FLOAT,
  DOUBLE,
  BYTES,
  STRING,
  RECORD,
  ENUM,
  ARRAY,
  MAP,
  UNION,
  FIXED,
};

enum class AvroTimeUnit : uint8_t {
  NONE,
  MILLIS,
  MICROS,
  NANOS,
};

struct AvroType {
 public:
  AvroType() : duckdb_type(LogicalType::INVALID) {}
  AvroType(
    AvroKind kind_p, LogicalType duckdb_type_p,
    child_list_t<AvroType> children_p = {},
    irs::containers::FlatHashMap<idx_t, optional_idx> union_child_map_p = {})
    : duckdb_type(std::move(duckdb_type_p)),
      children(std::move(children_p)),
      union_child_map(std::move(union_child_map_p)),
      kind(kind_p) {}

 public:
  bool HasFieldId() const {
    return field_id != std::numeric_limits<int32_t>::max();
  }
  int32_t GetFieldId() const {
    D_ASSERT(HasFieldId());
    return field_id;
  }

 public:
  // we use special transformation rules for unions with null:
  // 1) the null does not become a union entry and
  // 2) if there is only one entry the union disappears and is replaced by its
  // child
  static MultiFileColumnDefinition TransformAvroType(
    const std::string& name, const AvroType& avro_type) {
    std::vector<MultiFileColumnDefinition> children;

    LogicalType duckdb_type;
    auto id = avro_type.duckdb_type.id();
    switch (id) {
      case LogicalTypeId::STRUCT: {
        child_list_t<LogicalType> type_children;
        children.reserve(avro_type.children.size());
        type_children.reserve(avro_type.children.size());
        for (auto& child : avro_type.children) {
          auto child_col =
            TransformAvroType(child.first.GetIdentifierName(), child.second);
          type_children.emplace_back(child_col.name, child_col.type);
          children.push_back(std::move(child_col));
        }
        D_ASSERT(!type_children.empty());
        duckdb_type = LogicalType::STRUCT(std::move(type_children));
        break;
      }
      case LogicalTypeId::MAP:
      case LogicalTypeId::LIST: {
        if (avro_type.kind == AvroKind::ARRAY) {
          auto element =
            TransformAvroType("list", avro_type.children[0].second);
          if (id == LogicalTypeId::MAP) {
            auto& key_type = element.children[0].type;
            auto& value_type = element.children[1].type;
            duckdb_type = LogicalType::MAP(key_type, value_type);
            MultiFileColumnDefinition key_value("key_value", element.type);
            key_value.children = std::move(element.children);
            children.push_back(std::move(key_value));
          } else {
            duckdb_type = LogicalType::LIST(element.type);
            children.push_back(std::move(element));
          }
        } else {
          child_list_t<LogicalType> type_children;
          auto key = TransformAvroType("key", avro_type.children[0].second);
          auto value = TransformAvroType("value", avro_type.children[1].second);

          type_children.emplace_back(key.name, key.type);
          type_children.emplace_back(value.name, value.type);
          auto key_value_type = LogicalType::STRUCT(std::move(type_children));
          duckdb_type = LogicalType::MAP(key_value_type);

          MultiFileColumnDefinition key_value("key_value", key_value_type);
          key_value.children.push_back(std::move(key));
          key_value.children.push_back(std::move(value));
          children.push_back(std::move(key_value));
        }
        break;
      }
      case LogicalTypeId::UNION: {
        for (auto& child : avro_type.children) {
          if (child.second.duckdb_type == LogicalTypeId::SQLNULL) {
            continue;
          }
          auto member =
            TransformAvroType(child.first.GetIdentifierName(), child.second);
          children.push_back(std::move(member));
        }
        if (children.size() == 1) {
          children[0].name = Identifier(name);

          if (avro_type.HasFieldId()) {
            children[0].identifier = Value::INTEGER(avro_type.GetFieldId());
          }
          return std::move(children[0]);
        }
        if (children.empty()) {
          if (avro_type.children.empty()) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_BAD_COPY_FILE_FORMAT),
                            ERR_MSG("Empty union type"));
          }
          auto res = MultiFileColumnDefinition(name, LogicalType::SQLNULL);
          if (avro_type.HasFieldId()) {
            res.identifier = Value::INTEGER(avro_type.GetFieldId());
          }
          return res;
        }

        child_list_t<LogicalType> type_children;
        irs::containers::ReserveMore(type_children, children.size());
        for (auto& child : children) {
          type_children.emplace_back(child.name, child.type);
        }
        duckdb_type = LogicalType::UNION(std::move(type_children));
        break;
      }
      default:
        duckdb_type = LogicalType(avro_type.duckdb_type);
        break;
    }

    MultiFileColumnDefinition result(name, duckdb_type);
    result.children = std::move(children);
    if (avro_type.HasFieldId()) {
      result.identifier = Value::INTEGER(avro_type.GetFieldId());
    }
    return result;
  }

 public:
  LogicalType duckdb_type;
  child_list_t<AvroType> children;
  irs::containers::FlatHashMap<idx_t, optional_idx> union_child_map;
  int32_t field_id = std::numeric_limits<int32_t>::max();
  AvroTimeUnit unit = AvroTimeUnit::NONE;
  AvroKind kind = AvroKind::NULL_TYPE;
  idx_t fixed_size = 0;
};

struct AvroSchema {
  AvroType type;
  std::string root_name;
};

AvroSchema ParseAvroSchema(const std::string& json);

}  // namespace duckdb
