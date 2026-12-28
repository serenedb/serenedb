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

#include "iresearch/types/name/identifier.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/tableref.hpp"

namespace duckdb {

struct PivotColumnEntry {
  //! The set of values to match on (PIVOT only)
  std::vector<Value> values;
  //! The expression (UNPIVOT only)
  std::unique_ptr<ParsedExpression> expr;
  //! The alias of the pivot column entry
  Identifier alias;

  bool Equals(const PivotColumnEntry& other) const;
  PivotColumnEntry Copy() const;

  void Serialize(Serializer& serializer) const;
  static PivotColumnEntry Deserialize(Deserializer& source);
};

struct PivotValueElement {
  std::vector<Value> values;
  std::string name;
};

struct PivotColumn {
  //! The set of expressions to pivot on
  std::vector<std::unique_ptr<ParsedExpression>> pivot_expressions;
  //! The set of unpivot names
  std::vector<Identifier> unpivot_names;
  //! The set of values to pivot on
  std::vector<PivotColumnEntry> entries;
  //! The enum to read pivot values from (if any)
  Identifier pivot_enum;
  std::unique_ptr<QueryNode> subquery;

  std::string ToString() const;
  bool Equals(const PivotColumn& other) const;
  PivotColumn Copy() const;

  void Serialize(Serializer& serializer) const;
  static PivotColumn Deserialize(Deserializer& source);
};

//! Represents a PIVOT or UNPIVOT expression
class PivotRef : public TableRef {
 public:
  static constexpr const TableReferenceType TYPE = TableReferenceType::PIVOT;

 public:
  explicit PivotRef()
    : TableRef(TableReferenceType::PIVOT), include_nulls(false) {}

  //! The source table of the pivot
  std::unique_ptr<TableRef> source;
  //! The aggregates to compute over the pivot (PIVOT only)
  std::vector<std::unique_ptr<ParsedExpression>> aggregates;
  //! The names of the unpivot expressions (UNPIVOT only)
  std::vector<Identifier> unpivot_names;
  //! The set of pivots
  std::vector<PivotColumn> pivots;
  //! The groups to pivot over. If none are specified all columns not included
  //! in the pivots/aggregate are chosen.
  std::vector<Identifier> groups;
  //! Whether or not to include nulls in the result (UNPIVOT only)
  bool include_nulls;
  //! The set of values to pivot on (bound pivot only)
  std::vector<PivotValueElement> bound_pivot_values;
  //! The set of bound group names (bound pivot only)
  std::vector<Identifier> bound_group_names;
  //! The set of bound aggregate names (bound pivot only)
  std::vector<Identifier> bound_aggregate_names;

 public:
  std::string ToString() const override;
  bool Equals(const TableRef& other_p) const override;

  std::unique_ptr<TableRef> Copy() override;

  //! Deserializes a blob back into a PivotRef
  void Serialize(Serializer& serializer) const override;
  static std::unique_ptr<TableRef> Deserialize(Deserializer& source);
  void VerifyPivots(const Deserializer& deserializer) const;
};

}  // namespace duckdb
