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

#include <variant>

#include "server/execution/aggregate/group_top_n_table.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/operator.hpp"
#include "server/parser/group_by_node.hpp"

namespace duckdb {

class ClientContext;
class PhysicalHashAggregate;

struct HashAggregateGroupingData {
 public:
  HashAggregateGroupingData(GroupingSet& grouping_set,
                            const GroupedAggregateData& grouped_aggregate_data,
                            TupleDataValidityType group_validity)
    : table_data(std::in_place_type<RadixPartitionedHashTable>, grouping_set,
                 grouped_aggregate_data, group_validity) {}

 public:
  std::variant<RadixPartitionedHashTable, GroupTopNTable> table_data;

 public:
  template<typename F>
  decltype(auto) Visit(F&& f) const {
    return std::visit(std::forward<F>(f), table_data);
  }
  const GroupingSetTable& Table() const {
    return Visit([](const GroupingSetTable& table) -> const GroupingSetTable& {
      return table;
    });
  }
  bool ReturnsTopGroups() const {
    return std::holds_alternative<GroupTopNTable>(table_data);
  }
  bool ReturnsSortedGroups() const {
    const auto top_n = std::get_if<GroupTopNTable>(&table_data);
    return top_n && top_n->IsSorted();
  }
};

//! PhysicalHashAggregate is a group-by and aggregate implementation that uses a
//! hash table to perform the grouping This only contains read-only variables,
//! anything that is stateful instead gets stored in the Global/Local states
class PhysicalHashAggregate : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::HASH_GROUP_BY;

 public:
  PhysicalHashAggregate(PhysicalPlan& physical_plan, ClientContext& context,
                        std::vector<LogicalType> types,
                        std::vector<std::unique_ptr<Expression>> expressions,
                        idx_t estimated_cardinality)
    : PhysicalHashAggregate(physical_plan, context, std::move(types),
                            std::move(expressions), {}, estimated_cardinality) {
  }
  PhysicalHashAggregate(PhysicalPlan& physical_plan, ClientContext& context,
                        std::vector<LogicalType> types,
                        std::vector<std::unique_ptr<Expression>> expressions,
                        std::vector<std::unique_ptr<Expression>> groups_p,
                        idx_t estimated_cardinality)
    : PhysicalHashAggregate(physical_plan, context, std::move(types),
                            std::move(expressions), std::move(groups_p), {}, {},
                            estimated_cardinality,
                            TupleDataValidityType::CAN_HAVE_NULL_VALUES) {}
  PhysicalHashAggregate(
    PhysicalPlan& physical_plan, ClientContext& context,
    std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> expressions,
    std::vector<std::unique_ptr<Expression>> groups,
    std::vector<GroupingSet> grouping_sets,
    std::vector<std::vector<ProjectionIndex>> grouping_functions,
    idx_t estimated_cardinality, TupleDataValidityType group_validity,
    GroupLimit group_limit = {});

  //! The grouping sets
  GroupedAggregateData grouped_aggregate_data;

  std::vector<GroupingSet> grouping_sets;
  //! The radix partitioned hash tables (one per grouping set)
  std::vector<HashAggregateGroupingData> groupings;
  //! A recreation of the input chunk, with nulls for everything that isnt a
  //! group
  std::vector<LogicalType> input_group_types;

  std::vector<column_t> payload_columns;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  void LocalSourceFinished(ExecutionContext& context, GlobalSourceState& gstate,
                           LocalSourceState& lstate) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override { return true; }

  OrderPreservationType SourceOrder() const override {
    return groupings.size() == 1 && groupings[0].ReturnsSortedGroups()
             ? OrderPreservationType::FIXED_ORDER
             : OrderPreservationType::NO_ORDER;
  }

 public:
  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  bool IsSink() const override { return true; }
  PipelineSourceConsumption GetSourceConsumption() const override {
    return grouped_aggregate_data.StopsAtLimit()
             ? PipelineSourceConsumption::MAY_STOP_EARLY
             : PipelineSourceConsumption::ALL_INPUT;
  }

  bool ParallelSink() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  bool SinkOrderDependent() const override { return false; }
  bool ResultDependsOnOrder() const override {
    return AggregateObject::AnyDependsOnOrder(
      grouped_aggregate_data.aggregates);
  }
  bool TakesAnyRowOrder() const override {
    return !ResultDependsOnOrder() && !grouped_aggregate_data.StopsAtLimit();
  }

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  static optional_ptr<PhysicalHashAggregate> GetLimitable(
    PhysicalOperator& plan);
  struct AggregateColumnSource {
    optional_idx column;
    bool recoded = false;
  };
  static AggregateColumnSource AggregateColumn(PhysicalOperator& plan,
                                               idx_t column);
  bool TryFuseTopN(ClientContext& context, idx_t offset);
};

}  // namespace duckdb
