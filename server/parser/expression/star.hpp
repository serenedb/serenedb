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

#include <span>

#include "iresearch/types/name/identifier.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/qualified_name_set.hpp"

namespace duckdb {

enum class StarExpressionType : uint8_t {
  STAR,
  COLUMNS,
  UNPACKED,
  NONE,
};

struct SpelledColumn {
  QualifiedColumnName written;
  QualifiedColumnName found;
};

//! Represents a * expression in the SELECT clause
class StarExpression : public ParsedExpression {
 public:
  static constexpr const ExpressionClass TYPE = ExpressionClass::STAR;

 public:
  explicit StarExpression(Identifier relation_name_p = Identifier())
    : ParsedExpression(ExpressionType::STAR, ExpressionClass::STAR),
      relation_name(std::move(relation_name_p)) {}

 public:
  const Identifier& RelationName() const { return relation_name; }
  Identifier& RelationNameMutable() { return relation_name; }
  const qualified_column_set_t& ExcludeList() const { return exclude_list; }
  qualified_column_set_t& ExcludeListMutable() { return exclude_list; }
  const identifier_map_t<std::unique_ptr<ParsedExpression>>& ReplaceList()
    const {
    return replace_list;
  }
  identifier_map_t<std::unique_ptr<ParsedExpression>>& ReplaceListMutable() {
    return replace_list;
  }
  const qualified_column_map_t<Identifier>& RenameList() const {
    return rename_list;
  }
  qualified_column_map_t<Identifier>& RenameListMutable() {
    return rename_list;
  }
  void SetNamesInLists(std::span<const SpelledColumn> columns);
  const std::unique_ptr<ParsedExpression>& Expression() const { return expr; }
  std::unique_ptr<ParsedExpression>& ExpressionMutable() { return expr; }
  bool IsColumns() const { return columns; }
  bool& IsColumnsMutable() { return columns; }
  bool SkipsGenerated() const { return skips_generated; }
  void SkipGenerated() { skips_generated = true; }

  std::string ToString() const override;

  bool Equals(const ParsedExpression& other) const override;
  absl::HashState HashTo(absl::HashState state) const override;
  static bool IsIn(const ParsedExpression& a);
  static bool IsStar(const ParsedExpression& a);
  static bool IsRow(const ParsedExpression& a);
  static bool IsColumns(const ParsedExpression& a);
  static bool IsColumnsUnpacked(const ParsedExpression& a);

  std::unique_ptr<ParsedExpression> Copy() const override;

  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<ParsedExpression> Deserialize(
    Deserializer& deserializer);

 private:
  //! Whether or not this is a COLUMNS expression
  bool columns = false;
  bool skips_generated = false;
  //! The relation name in case of tbl.*, or empty if this is a normal *
  Identifier relation_name;
  //! List of columns to exclude from the STAR expression
  qualified_column_set_t exclude_list;
  //! List of columns to replace with another expression
  identifier_map_t<std::unique_ptr<ParsedExpression>> replace_list;
  //! List of columns to rename
  qualified_column_map_t<Identifier> rename_list;
  //! The expression to select the columns (regular expression or list)
  std::unique_ptr<ParsedExpression> expr;
};

}  // namespace duckdb
