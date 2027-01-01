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

#include <memory>
#include <string>

#include "iresearch/io/files/buffered_file_writer.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/types/variant/variant.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"

namespace duckdb {

struct ShreddingType;
class ClientContext;

struct ChildShreddingTypes {
 public:
  ChildShreddingTypes();

 public:
  ChildShreddingTypes Copy() const;

 public:
  std::unique_ptr<irs::containers::FlatHashMap<std::string, ShreddingType>>
    types;
};

struct ShreddingType {
 public:
  ShreddingType() {}
  explicit ShreddingType(const LogicalType& type) : set(true), type(type) {}

 public:
  ShreddingType Copy() const;

 public:
  static ShreddingType GetShreddingTypes(const Value& val,
                                         ClientContext& context);
  void AddChild(const Identifier& name, ShreddingType&& child) {
    children.types->emplace(name, std::move(child));
  }
  optional_ptr<const ShreddingType> GetChild(const Identifier& name) const;

 public:
  bool set = false;
  LogicalType type;
  ChildShreddingTypes children;
};

}  // namespace duckdb
