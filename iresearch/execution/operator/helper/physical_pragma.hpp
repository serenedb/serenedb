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

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/parsed_data/bound_pragma_info.hpp"

namespace duckdb {

//! PhysicalPragma represents the PRAGMA operator
class PhysicalPragma : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::PRAGMA;

 public:
  PhysicalPragma(PhysicalPlan& physical_plan,
                 std::unique_ptr<BoundPragmaInfo> info_p,
                 idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::PRAGMA,
                       {LogicalType::BOOLEAN}, estimated_cardinality),
      info(std::move(info_p)) {}

  //! The context of the call
  std::unique_ptr<BoundPragmaInfo> info;

 public:
  // Source interface
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
};

}  // namespace duckdb
