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

#include "iresearch/utils/containers/reference_map.hpp"
#include "server/execution/aggregate/distinct_aggregate_data.hpp"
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
  HashAggregateGroupingData(
    GroupingSet& grouping_set_p,
    const GroupedAggregateData& grouped_aggregate_data,
    std::unique_ptr<DistinctAggregateCollectionInfo>& info,
    TupleDataValidityType group_validity,
    TupleDataValidityType distinct_validity);

 public:
  std::variant<RadixPartitionedHashTable, GroupTopNTable> table_data;
  std::unique_ptr<DistinctAggregateData> distinct_data;

 public:
  bool HasDistinct() const { return distinct_data != nullptr; }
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

struct HashAggregateGroupingGlobalState {
 public:
  HashAggregateGroupingGlobalState(const HashAggregateGroupingData& data,
                                   ClientContext& context,
                                   const AggregateInput& input);
  // Radix state of the GROUPING_SET ht
  std::unique_ptr<GlobalSinkState> table_state;
  // State of the DISTINCT aggregates of this GROUPING_SET
  std::unique_ptr<DistinctAggregateState> distinct_state;
};

struct HashAggregateGroupingLocalState {
 public:
  HashAggregateGroupingLocalState(const PhysicalHashAggregate& op,
                                  const HashAggregateGroupingData& data,
                                  ExecutionContext& context);

 public:
  // Radix state of the GROUPING_SET ht
  std::unique_ptr<LocalSinkState> table_state;
  // Local states of the DISTINCT aggregates hashtables
  std::vector<std::unique_ptr<LocalSinkState>> distinct_states;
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
                            TupleDataValidityType::CAN_HAVE_NULL_VALUES,
                            TupleDataValidityType::CAN_HAVE_NULL_VALUES) {}
  PhysicalHashAggregate(
    PhysicalPlan& physical_plan, ClientContext& context,
    std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> expressions,
    std::vector<std::unique_ptr<Expression>> groups,
    std::vector<GroupingSet> grouping_sets,
    std::vector<std::vector<ProjectionIndex>> grouping_functions,
    idx_t estimated_cardinality, TupleDataValidityType group_validity,
    TupleDataValidityType distinct_validity);

  //! The grouping sets
  GroupedAggregateData grouped_aggregate_data;

  std::vector<GroupingSet> grouping_sets;
  //! The radix partitioned hash tables (one per grouping set)
  std::vector<HashAggregateGroupingData> groupings;
  std::unique_ptr<DistinctAggregateCollectionInfo> distinct_collection_info;
  //! A recreation of the input chunk, with nulls for everything that isnt a
  //! group
  std::vector<LogicalType> input_group_types;

  //! Filters given to Sink and friends
  std::vector<idx_t> non_distinct_filter;
  std::vector<idx_t> distinct_filter;

  reference_map_t<const Expression, size_t> filter_indexes;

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
                            OperatorSinkFinalizeInput& input) const override {
    return FinalizeInternal(pipeline, event, context, input.global_state, true);
  }
  SinkFinalizeType FinalizeInternal(Pipeline& pipeline, Event& event,
                                    ClientContext& context,
                                    GlobalSinkState& gstate,
                                    bool check_distinct) const;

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
  irs::RowUse UsesRows() const override {
    if (ResultDependsOnOrder() || grouped_aggregate_data.StopsAtLimit()) {
      return irs::RowUse::InOrder;
    }
    return AggregateObject::AllIgnoreRepeats(grouped_aggregate_data.aggregates)
             ? irs::RowUse::EachOnce
             : irs::RowUse::AnyOrder;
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

 private:
  //! When we only have distinct aggregates, we can delay adding groups to the
  //! main ht
  bool CanSkipRegularSink() const;

  //! Finalize the distinct aggregates
  SinkFinalizeType FinalizeDistinct(Pipeline& pipeline, Event& event,
                                    ClientContext& context,
                                    GlobalSinkState& gstate) const;
  //! Combine the distinct aggregates
  void CombineDistinct(ExecutionContext& context,
                       OperatorSinkCombineInput& input) const;
  //! Sink the distinct aggregates for a single grouping
  void SinkDistinctGrouping(ExecutionContext& context, DataChunk& chunk,
                            OperatorSinkInput& input, idx_t grouping_idx) const;
  //! Sink the distinct aggregates
  void SinkDistinct(ExecutionContext& context, DataChunk& chunk,
                    OperatorSinkInput& input) const;
};

}  // namespace duckdb
