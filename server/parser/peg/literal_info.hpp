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

#include <cstdint>

#include "server/parser/peg/keywords/categories.hpp"

namespace duckdb {

//! A grammar-local literal ID and opaque keyword properties.
class LiteralInfo {
 public:
  //! Zero denotes an unknown literal with no keyword flags, such as a
  //! non-keyword identifier.
  LiteralInfo() : literal_id(0) {}
  explicit LiteralInfo(
    uint16_t literal_id,
    keyword_categories_t category_flags = keyword_categories_t())
    : literal_id(literal_id), category_flags(category_flags) {}

  //! Zero means no grammar-local ID has been assigned; keyword flags may still
  //! be present.
  uint16_t LiteralId() const { return literal_id; }

  keyword_categories_t CategoryFlags() const { return category_flags; }

  void AddCategories(keyword_categories_t flags) { category_flags |= flags; }

  bool IsKeyword() const { return category_flags != keyword_categories_t(); }

  bool HasAnyFlags(keyword_categories_t mask) const {
    return (category_flags & mask) != keyword_categories_t();
  }

  bool operator==(const LiteralInfo& other) const = default;

 private:
  uint16_t literal_id = 0;
  keyword_categories_t category_flags = keyword_categories_t();
};

}  // namespace duckdb
