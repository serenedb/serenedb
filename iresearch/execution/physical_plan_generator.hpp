//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/physical_plan_generator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/logical_tokens.hpp"
#include "iresearch/planner/joinside.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/common/reference_map.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/node_hash_set.hpp"

namespace duckdb {
struct BoundLimitNode;
class ClientContext;
class ColumnDataCollection;
class PipelineBroadcastExchange;
class PhysicalRecursiveCTEStateScan;

struct RecursiveCTEPlanningInfo {
	bool using_key = false;
	std::vector<idx_t> distinct_indices;
	std::vector<idx_t> payload_indices;
	std::vector<LogicalType> hash_key_types;
	std::vector<LogicalType> aggregate_types;
	std::vector<bool> key_requires_normalization;
	std::vector<std::reference_wrapper<PhysicalRecursiveCTEStateScan>> state_scans;
};

class PhysicalPlan {
public:
	explicit PhysicalPlan(Allocator &allocator) : arena(allocator) {};

	~PhysicalPlan() {
		// Call the destructor of each physical operator.
		for (auto &op : ops) {
			auto &op_ref = op.get();
			op_ref.~PhysicalOperator();
		}
	}

public:
	template <class T, class... ARGS>
	PhysicalOperator &Make(ARGS &&... args) {
		static_assert(std::is_base_of<PhysicalOperator, T>::value, "T must be a physical operator");
		auto ptr = arena.Make<T>(*this, std::forward<ARGS>(args)...);
		ops.push_back(*ptr);
		return *ptr;
	}

	PhysicalOperator &Root() {
		D_ASSERT(root);
		return *root;
	}
	void SetRoot(PhysicalOperator &op) {
		root = op;
	}
	//! Get a reference to the arena.
	ArenaAllocator &ArenaRef() {
		return arena;
	}

private:
	//! The arena allocator storing the physical operator memory.
	ArenaAllocator arena;
	//! References to the physical operators.
	std::vector<std::reference_wrapper<PhysicalOperator>> ops;
	//! The root of the physical plan.
	optional_ptr<PhysicalOperator> root;
};

//! The physical plan generator generates a physical execution plan from a logical query plan.
class PhysicalPlanGenerator {
public:
	explicit PhysicalPlanGenerator(ClientContext &context);
	~PhysicalPlanGenerator();

	LogicalDependencyList dependencies;
	//! Recursive CTEs require at least one ChunkScan, referencing the working_table.
	//! This data structure is used to establish it.
	irs::containers::NodeHashMap<TableIndex, std::shared_ptr<ColumnDataCollection>> recursive_cte_tables;
	//! Materialized CTEs that are executed through a streaming exchange
	irs::containers::NodeHashMap<TableIndex, std::shared_ptr<PipelineBroadcastExchange>> materialized_cte_exchanges;
	//! Used to reference the recurring tables
	irs::containers::NodeHashMap<TableIndex, std::shared_ptr<ColumnDataCollection>> recurring_cte_tables;
	//! Physical planning information for recursive CTE state references.
	irs::containers::NodeHashMap<TableIndex, RecursiveCTEPlanningInfo> recursive_cte_planning;
	//! Materialized CTE ids must be collected.
	irs::containers::NodeHashMap<TableIndex, std::vector<std::reference_wrapper<const PhysicalOperator>>> materialized_ctes;
	irs::containers::NodeHashMap<TableIndex, OrderPreservationType> materialized_cte_orders;
	struct MaterializedCTEShape {
		bool definition_has_side_effects;
		bool contains_recursive_cte;
	};
	irs::containers::NodeHashMap<TableIndex, MaterializedCTEShape> materialized_cte_shapes;
	//! The index for duplicate eliminated joins.
	idx_t delim_index = 0;
	//! Tracks whether we are planning the recursive member of a recursive CTE.
	idx_t planning_recursive_cte_depth = 0;

public:
	//! Creates and returns the physical plan from the logical operator.
	//! Performs a verification pass.
	std::unique_ptr<PhysicalPlan> Plan(std::unique_ptr<LogicalOperator> logical);
	PhysicalOperator &CreatePlan(LogicalOperator &op);

	//! Whether or not we can (or should) use a batch-index based operator for executing the given sink
	static bool UseBatchIndex(ClientContext &context, PhysicalOperator &plan);
	//! Whether or not we should preserve insertion order for executing the given sink
	static bool PreserveInsertionOrder(ClientContext &context, PhysicalOperator &plan);
	//! The order preservation type of the given operator decided by recursively looking at its children
	static OrderPreservationType OrderPreservationRecursive(PhysicalOperator &op);
	//! Determine whether a child has a single value partitioning for the given expressions.
	static bool HasSingleValuePartitions(ClientContext &context, const std::vector<std::unique_ptr<Expression>> &partitions,
	                                     PhysicalOperator &child, std::vector<column_t> &partition_columns);
	//! Make a physical operator in the physical plan.
	template <class T, class... ARGS>
	PhysicalOperator &Make(ARGS &&... args) {
		return physical_plan->Make<T>(std::forward<ARGS>(args)...);
	}

public:
	//! Plans the copy without expanding op.file_path
	PhysicalOperator &CreatePlan(LogicalCopyToFile &op, PhysicalOperator &plan);

protected:
	PhysicalOperator &CreatePlan(LogicalAggregate &op);
	PhysicalOperator &CreatePlan(LogicalAnyJoin &op);
	PhysicalOperator &CreatePlan(LogicalColumnDataGet &op);
	PhysicalOperator &CreatePlan(LogicalComparisonJoin &op);
	PhysicalOperator &CreatePlan(LogicalCopyDatabase &op);
	PhysicalOperator &CreatePlan(LogicalCreate &op);
	PhysicalOperator &CreatePlan(LogicalCreateTable &op);
	PhysicalOperator &CreatePlan(LogicalCreateIndex &op);
	PhysicalOperator &CreatePlan(LogicalCreateSecret &op);
	PhysicalOperator &CreatePlan(LogicalCrossProduct &op);
	PhysicalOperator &CreatePlan(LogicalDelete &op);
	PhysicalOperator &CreatePlan(LogicalDelimGet &op);
	PhysicalOperator &CreatePlan(LogicalDistinct &op);
	PhysicalOperator &CreatePlan(LogicalDummyScan &expr);
	PhysicalOperator &CreatePlan(LogicalEmptyResult &op);
	PhysicalOperator &CreatePlan(LogicalExpressionGet &op);
	PhysicalOperator &CreatePlan(LogicalExport &op);
	PhysicalOperator &CreatePlan(LogicalFilter &op);
	PhysicalOperator &CreatePlan(LogicalGet &op);
	PhysicalOperator &CreatePlan(LogicalLimit &op);
	PhysicalOperator &CreatePlan(LogicalLookupJoin &op);
	PhysicalOperator &CreatePlan(LogicalMergeInto &op);
	PhysicalOperator &CreatePlan(LogicalOrder &op);
	PhysicalOperator &CreatePlan(LogicalTopN &op);
	PhysicalOperator &CreatePlan(LogicalPositionalJoin &op);
	PhysicalOperator &CreatePlan(LogicalProjection &op);
	PhysicalOperator &CreatePlan(LogicalInsert &op);
	PhysicalOperator &CreatePlan(LogicalCopyToFile &op);
	PhysicalOperator &CreatePlan(LogicalExplain &op);
	PhysicalOperator &CreatePlan(LogicalSetOperation &op);
	PhysicalOperator &CreatePlan(LogicalUpdate &op);
	PhysicalOperator &CreatePlan(LogicalPrepare &expr);
	PhysicalOperator &CreatePlan(LogicalWindow &expr);
	PhysicalOperator &CreatePlan(LogicalExecute &op);
	PhysicalOperator &CreatePlan(LogicalPragma &op);
	PhysicalOperator &CreatePlan(LogicalSample &op);
	PhysicalOperator &CreatePlan(LogicalSecureView &op);
	PhysicalOperator &CreatePlan(LogicalSet &op);
	PhysicalOperator &CreatePlan(LogicalReset &op);
	PhysicalOperator &CreatePlan(LogicalAlter &op);
	PhysicalOperator &CreatePlan(LogicalAttach &op);
	PhysicalOperator &CreatePlan(LogicalConnect &op);
	PhysicalOperator &CreatePlan(LogicalExternalResource &op);
	PhysicalOperator &CreatePlan(LogicalDetach &op);
	PhysicalOperator &CreatePlan(LogicalDisconnect &op);
	PhysicalOperator &CreatePlan(LogicalDiscard &op);
	PhysicalOperator &CreatePlan(LogicalCheckpoint &op);
	PhysicalOperator &CreatePlan(LogicalExecuteJob &op);
	PhysicalOperator &CreatePlan(LogicalReindex &op);
	PhysicalOperator &CreatePlan(LogicalDrop &op);
	PhysicalOperator &CreatePlan(LogicalTransaction &op);
	PhysicalOperator &CreatePlan(LogicalVacuum &op);
	PhysicalOperator &CreatePlan(LogicalUnnest &op);
	PhysicalOperator &CreatePlan(LogicalRecursiveCTE &op);
	PhysicalOperator &CreatePlan(LogicalMaterializedCTE &op);
	PhysicalOperator &CreatePlan(LogicalCTERef &op);
	PhysicalOperator &CreatePlan(LogicalPivot &op);

	PhysicalOperator &PlanAsOfJoin(LogicalComparisonJoin &op);
	PhysicalOperator &PlanComparisonJoin(LogicalComparisonJoin &op);
	//! Pruning projection maps lifted off a join whose physical operator emits full input widths
	struct PrunedJoinProjection {
		bool active = false;
		bool expanded_left = false;
		bool expanded_right = false;
		std::vector<ProjectionIndex> left_map;
		std::vector<ProjectionIndex> right_map;
		std::vector<LogicalType> original_types;
	};
	PrunedJoinProjection ExtractPrunedJoinProjection(LogicalJoin &op, const PhysicalOperator &left,
	                                                 const PhysicalOperator &right, bool expand_left,
	                                                 bool expand_right);
	PhysicalOperator &RestorePrunedJoinProjection(LogicalJoin &op, PhysicalOperator &join, PrunedJoinProjection info);
	PhysicalOperator &PlanDelimJoin(LogicalComparisonJoin &op);
	PhysicalOperator &ExtractAggregateExpressions(PhysicalOperator &child, std::vector<std::unique_ptr<Expression>> &expressions,
	                                              std::vector<std::unique_ptr<Expression>> &groups,
	                                              optional_ptr<std::vector<GroupingSet>> grouping_sets);

private:
	ClientContext &context;
	std::unique_ptr<PhysicalPlan> physical_plan;
	reference_set_t<const PhysicalOperator> non_repeatable_operators;
	bool subtree_has_side_effects = false;

private:
	PhysicalOperator &CreatePlanInternal(LogicalOperator &op);
	PhysicalOperator &ResolveAndPlan(std::unique_ptr<LogicalOperator> logical);
	std::unique_ptr<PhysicalPlan> PlanInternal(LogicalOperator &logical);
	bool PreserveInsertionOrder(PhysicalOperator &plan);
	bool UseBatchIndex(PhysicalOperator &plan);
	optional_ptr<PhysicalOperator> TryConsumeTopN(LogicalOperator &child, idx_t order_count,
	                                              const std::vector<ProjectionIndex> &projection_map,
	                                              const BoundLimitNode &limit, const BoundLimitNode &offset);
	optional_ptr<PhysicalOperator> PlanAsOfLoopJoin(LogicalComparisonJoin &op, PhysicalOperator &probe,
	                                                PhysicalOperator &build, idx_t join_cardinality);
	optional_ptr<PhysicalOperator> PlanAsOfInequalityJoin(LogicalComparisonJoin &op, PhysicalOperator &probe,
	                                                      PhysicalOperator &build, const idx_t lhs_cardinality,
	                                                      const idx_t rhs_cardinality);
};
} // namespace duckdb
