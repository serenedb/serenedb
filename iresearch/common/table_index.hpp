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

#include <functional>

#include "iresearch/common/typed_index.hpp"

namespace duckdb {

struct TableIndex : public TypedIndex<TableIndex> {
  using TypedIndex::TypedIndex;
};

}  // namespace duckdb
namespace std {

template<>
struct hash<duckdb::TableIndex> {
  size_t operator()(const duckdb::TableIndex& tbl_index) const {
    return std::hash<uint64_t>{}(tbl_index.index);
  }
};

}  // namespace std
