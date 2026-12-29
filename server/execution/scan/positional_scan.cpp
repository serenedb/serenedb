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

#include "server/execution/scan/positional_scan.hpp"

#include <utility>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/planner/expression/conjunction.hpp"

namespace duckdb {

PhysicalPositionalScan::PhysicalPositionalScan(PhysicalPlan& physical_plan,
                                               std::vector<LogicalType> types,
                                               PhysicalOperator& left,
                                               PhysicalOperator& right)
  : PhysicalOperator(
      physical_plan, PhysicalOperatorType::POSITIONAL_SCAN, std::move(types),
      std::max(left.estimated_cardinality, right.estimated_cardinality)) {
  // Manage the children ourselves
  if (left.type == PhysicalOperatorType::TABLE_SCAN) {
    child_tables.emplace_back(left);
  } else if (left.type == PhysicalOperatorType::POSITIONAL_SCAN) {
    auto& left_scan = downCast<PhysicalPositionalScan>(left);
    child_tables = std::move(left_scan.child_tables);
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Invalid left input for PhysicalPositionalScan"));
  }

  if (right.type == PhysicalOperatorType::TABLE_SCAN) {
    child_tables.emplace_back(right);
  } else if (right.type == PhysicalOperatorType::POSITIONAL_SCAN) {
    auto& right_scan = downCast<PhysicalPositionalScan>(right);
    auto& right_tables = right_scan.child_tables;
    child_tables.reserve(child_tables.size() + right_tables.size());
    std::move(right_tables.begin(), right_tables.end(),
              std::back_inserter(child_tables));
  } else {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Invalid right input for PhysicalPositionalScan"));
  }
}

class PositionalScanGlobalSourceState : public GlobalSourceState {
 public:
  PositionalScanGlobalSourceState(ClientContext& context,
                                  const PhysicalPositionalScan& op) {
    for (const auto& table : op.child_tables) {
      global_states.emplace_back(table.get().GetGlobalSourceState(
        context, OperatorPartitionInfo::InOrder()));
    }
  }

  std::vector<std::unique_ptr<GlobalSourceState>> global_states;

  idx_t MaxThreads() override { return 1; }
};

class PositionalTableScanner {
 public:
  PositionalTableScanner(ExecutionContext& context, PhysicalOperator& table_p,
                         GlobalSourceState& gstate_p)
    : table(table_p),
      global_state(gstate_p),
      source_count(0),
      source_offset(0),
      exhausted(false) {
    local_state = table.GetLocalSourceState(context, gstate_p);
    source.Initialize(Allocator::Get(context.client), table.types);
  }

  idx_t Refill(ExecutionContext& context) {
    if (source_offset >= source_count) {
      if (!exhausted) {
        source.Reset();
        source_count = 0;

        InterruptState interrupt_state;
        OperatorSourceInput source_input{global_state, *local_state,
                                         interrupt_state};
        auto source_result = SourceResultType::HAVE_MORE_OUTPUT;
        while (source_result == SourceResultType::HAVE_MORE_OUTPUT &&
               source_count == 0) {
          // TODO: this could as well just be propagated further, but for now
          // iterating it is
          source_result = table.GetData(context, source, source_input);
          source_count = source.size();
          if (source_result == SourceResultType::BLOCKED) {
            THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                            ERR_MSG("Unexpected interrupt from table Source in "
                                    "PositionalTableScanner refill"));
          }
        }
      }
      source_offset = 0;
    }

    const auto available = source_count - source_offset;
    if (!available) {
      if (!exhausted) {
        source.Reset();
        source_count = 0;
        for (idx_t i = 0; i < source.ColumnCount(); ++i) {
          auto& vec = source.data[i];
          ConstantVector::SetNull(vec, count_t(STANDARD_VECTOR_SIZE));
        }
        exhausted = true;
      }
    }

    return available;
  }

  idx_t CopyData(ExecutionContext& context, DataChunk& output,
                 const idx_t count, const idx_t col_offset) {
    if (!source_offset && (source_count >= count || exhausted)) {
      // Fast track: aligned and has enough data
      for (idx_t i = 0; i < source.ColumnCount(); ++i) {
        output.data[col_offset + i].Reference(source.data[i]);
      }
      source_offset += count;
    } else {
      // Copy data
      for (idx_t target_offset = 0; target_offset < count;) {
        const auto needed = count - target_offset;
        const auto available =
          exhausted ? needed : (source_count - source_offset);
        const auto copy_count = std::min(needed, available);
        const auto source_end = source_offset + copy_count;
        for (idx_t i = 0; i < source.ColumnCount(); ++i) {
          VectorOperations::Copy(source.data[i], output.data[col_offset + i],
                                 source_end, source_offset, target_offset);
        }
        target_offset += copy_count;
        source_offset += copy_count;
        Refill(context);
      }
    }

    return source.ColumnCount();
  }

  ProgressData GetProgress(ClientContext& context) {
    return table.GetProgress(context, global_state);
  }

  PhysicalOperator& table;
  GlobalSourceState& global_state;
  std::unique_ptr<LocalSourceState> local_state;
  DataChunk source;
  idx_t source_count;
  idx_t source_offset;
  bool exhausted;
};

class PositionalScanLocalSourceState : public LocalSourceState {
 public:
  PositionalScanLocalSourceState(ExecutionContext& context,
                                 PositionalScanGlobalSourceState& gstate,
                                 const PhysicalPositionalScan& op) {
    for (size_t i = 0; i < op.child_tables.size(); ++i) {
      auto& child = op.child_tables[i];
      auto& global_state = *gstate.global_states[i];
      scanners.emplace_back(
        std::make_unique<PositionalTableScanner>(context, child, global_state));
    }
  }

  std::vector<std::unique_ptr<PositionalTableScanner>> scanners;
};

std::unique_ptr<LocalSourceState> PhysicalPositionalScan::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  return std::make_unique<PositionalScanLocalSourceState>(
    context, downCast<PositionalScanGlobalSourceState>(gstate), *this);
}

std::unique_ptr<GlobalSourceState> PhysicalPositionalScan::GetGlobalSourceState(
  ClientContext& context) const {
  return std::make_unique<PositionalScanGlobalSourceState>(context, *this);
}

SourceResultType PhysicalPositionalScan::GetDataInternal(
  ExecutionContext& context, DataChunk& output,
  OperatorSourceInput& input) const {
  auto& lstate = downCast<PositionalScanLocalSourceState>(input.local_state);

  // Find the longest source block
  idx_t count = 0;
  for (auto& scanner : lstate.scanners) {
    count = std::max(count, scanner->Refill(context));
  }

  // All done?
  if (!count) {
    return SourceResultType::FINISHED;
  }

  // Copy or reference the source columns
  idx_t col_offset = 0;
  for (auto& scanner : lstate.scanners) {
    col_offset += scanner->CopyData(context, output, count, col_offset);
  }

  output.SetChildCardinality(count);
  return SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalPositionalScan::GetProgress(
  ClientContext& context, GlobalSourceState& gstate_p) const {
  auto& gstate = downCast<PositionalScanGlobalSourceState>(gstate_p);

  ProgressData res;

  for (size_t t = 0; t < child_tables.size(); ++t) {
    res.Add(
      child_tables[t].get().GetProgress(context, *gstate.global_states[t]));
  }

  return res;
}

bool PhysicalPositionalScan::Equals(const PhysicalOperator& other_p) const {
  if (type != other_p.type) {
    return false;
  }

  auto& other = downCast<PhysicalPositionalScan>(other_p);
  if (child_tables.size() != other.child_tables.size()) {
    return false;
  }
  for (size_t i = 0; i < child_tables.size(); ++i) {
    if (!child_tables[i].get().Equals(other.child_tables[i])) {
      return false;
    }
  }

  return true;
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalPositionalScan::GetChildren() const {
  auto result = PhysicalOperator::GetChildren();
  for (auto& entry : child_tables) {
    result.push_back(entry.get());
  }
  return result;
}

}  // namespace duckdb
