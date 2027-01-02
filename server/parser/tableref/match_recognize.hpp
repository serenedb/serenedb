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

#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "server/parser/parsed_expression.hpp"
#include "server/parser/query_node.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

enum class MatchRecognizeRows : uint8_t {
  MATCH_RECOGNIZE_ROWS_DEFAULT = 1, /* no option specified */
  MATCH_RECOGNIZE_ROWS_ONE = 2,     /* ONE ROW PER MATCH */
  MATCH_RECOGNIZE_ROWS_ALL = 3,     /* ALL ROWS PER MATCH */
  MATCH_RECOGNIZE_ROWS_ALL_OMIT_EMPTY =
    4, /* ALL ROWS PER MATCH OMIT EMPTY MATCHES */
  MATCH_RECOGNIZE_ROWS_ALL_UNMATCHED =
    5, /* ALL ROWS PER MATCH WITH UNMATCHED ROWS */
};

//! Whether this reports one row per match or the rows of the match
inline bool MatchRecognizeReportsRows(MatchRecognizeRows rows) {
  return rows == MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL ||
         rows == MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL_OMIT_EMPTY ||
         rows == MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_ALL_UNMATCHED;
}

enum class MatchRecognizeAfterMatch : uint8_t {
  MATCH_RECOGNIZE_AFTER_MATCH_DEFAULT = 1,  /* no option specified */
  MATCH_RECOGNIZE_AFTER_MATCH_NEXT_ROW = 2, /* AFTER MATCH SKIP TO NEXT ROW */
  MATCH_RECOGNIZE_AFTER_MATCH_LAST_ROW = 3, /* AFTER MATCH SKIP PAST LAST ROW */
  MATCH_RECOGNIZE_AFTER_MATCH_FIRST_VAR = 4, /* AFTER MATCH SKIP TO FIRST var */
  MATCH_RECOGNIZE_AFTER_MATCH_LAST_VAR = 5,  /* AFTER MATCH SKIP TO LAST var */
};

//! A PATTERN quantifier - an unset bound means "unbounded" in that direction
struct MatchRecognizeQuantifier {
  optional_idx min_count;
  optional_idx max_count;
  //! A trailing ?: prefer the fewest repetitions rather than the most
  bool reluctant = false;
};

//! An AFTER MATCH SKIP clause, with the target variable for the TO FIRST/LAST
//! forms
struct MatchRecognizeAfterMatchClause {
  MatchRecognizeAfterMatch after_match =
    MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_DEFAULT;
  std::string variable;
};

//! A SUBSET names a union of pattern variables
struct MatchRecognizeSubset {
  std::string name;
  std::vector<std::string> members;

  bool operator==(const MatchRecognizeSubset&) const = default;

  std::string ToString() const;

  void Serialize(Serializer& serializer) const;
  static MatchRecognizeSubset Deserialize(Deserializer& deserializer);
};

//! Which clause of a MATCH_RECOGNIZE body this is. The clauses may be written
//! in any order, so the parser collects them and the transformer sorts out
//! which is which.
enum class MatchRecognizeClauseKind : uint8_t {
  PARTITION,
  ORDER_BY,
  MEASURES,
  ROWS,
  SKIP,
  PATTERN,
  SUBSET,
  DEFINE,
};

struct MatchRecognizeClause {
  MatchRecognizeClauseKind kind = MatchRecognizeClauseKind::PATTERN;
  MatchRecognizeRows rows = MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_DEFAULT;
  //! DEFINE AUTO: take each variable's condition from the column of the same
  //! name
  bool define_auto = false;
  //! PARTITION, MEASURES and DEFINE
  std::vector<std::unique_ptr<ParsedExpression>> expressions;
  std::vector<OrderByNode> order_by;
  std::vector<MatchRecognizeSubset> subsets;
  MatchRecognizeAfterMatchClause skip;
  std::unique_ptr<ParsedExpression> pattern;
};

struct MatchRecognizeConfig {
  std::vector<std::unique_ptr<ParsedExpression>> partition_expressions;
  std::vector<OrderByNode> order_by_expressions;
  std::vector<std::unique_ptr<ParsedExpression>> measures_expression_list;
  std::vector<std::unique_ptr<ParsedExpression>> defines_expression_list;
  MatchRecognizeRows rows_per_match =
    MatchRecognizeRows::MATCH_RECOGNIZE_ROWS_DEFAULT;
  MatchRecognizeAfterMatch after_match =
    MatchRecognizeAfterMatch::MATCH_RECOGNIZE_AFTER_MATCH_DEFAULT;
  //! DEFINE AUTO: take each variable's condition from the column of the same
  //! name
  bool define_auto = false;
  //! The target pattern variable for the SKIP TO FIRST/LAST forms, empty for
  //! the other forms
  std::string after_match_variable;
  std::unique_ptr<ParsedExpression> pattern;
  std::vector<MatchRecognizeSubset> subsets;

  std::unique_ptr<MatchRecognizeConfig> Copy() const;
  bool Equals(const MatchRecognizeConfig& other) const;

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<MatchRecognizeConfig> Deserialize(
    Deserializer& deserializer);
};

//! A MATCH_RECOGNIZE clause applied to a table reference
class MatchRecognizeRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE =
    TableReferenceType::MATCH_RECOGNIZE;

  std::unique_ptr<TableRef> input;
  std::unique_ptr<MatchRecognizeConfig> config;

 private:
  MatchRecognizeRef() : TableRef(TableReferenceType::MATCH_RECOGNIZE) {}

 public:
  MatchRecognizeRef(std::unique_ptr<TableRef> input_p,
                    std::unique_ptr<MatchRecognizeConfig> config_p)
    : TableRef(TableReferenceType::MATCH_RECOGNIZE),
      input(std::move(input_p)),
      config(std::move(config_p)) {}

 public:
  std::string ToString() const override;
  bool Equals(const TableRef& other_p) const override;

  std::unique_ptr<TableRef> Copy() const override;

  //! Deserializes a blob back into a MatchRecognizeRef
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
};

}  // namespace duckdb
