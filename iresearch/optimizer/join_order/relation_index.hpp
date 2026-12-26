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

#include "iresearch/common/common.hpp"
#include "iresearch/common/typed_index.hpp"

namespace duckdb {

struct RelationIndex : public TypedIndex<RelationIndex> {
  using TypedIndex::TypedIndex;
};

}  // namespace duckdb
namespace std {

template<>
struct hash<duckdb::RelationIndex> {
  size_t operator()(const duckdb::RelationIndex& rel_index) const {
    return std::hash<uint64_t>{}(rel_index.index);
  }
};

}  // namespace std
