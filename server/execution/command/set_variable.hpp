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

#include "iresearch/types/string_type.hpp"
#include "server/execution/operator.hpp"

namespace duckdb {

//! PhysicalSet represents a SET of a variable (e.g. SET $a = 42)
class PhysicalSetVariable : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::SET_VARIABLE;

 public:
  PhysicalSetVariable(PhysicalPlan& physical_plan, const Identifier& name_p,
                      idx_t estimated_cardinality);

 public:
  // Source interface
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override {
    return SourceResultType::FINISHED;
  }

  bool IsSource() const override { return true; }

 public:
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;

  bool IsSink() const override { return true; }

 public:
  string_t name;
};

}  // namespace duckdb
