// this file is used to instantiate symbols for LLDB so e.g.
// vector and unique_ptr can be accessed from the debugger

#ifdef DEBUG

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/list.hpp"
#include "iresearch/common/types/column/column_data_allocator.hpp"
#include "iresearch/common/types/column/column_data_collection.hpp"
#include <vector>
#include "iresearch/execution/aggregate_hashtable.hpp"
#include "iresearch/execution/column_binding_resolver.hpp"
#include "iresearch/execution/join_hashtable.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/optimizer/join_order/join_order_optimizer.hpp"
#include "iresearch/optimizer/rule.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parser/constraint.hpp"
#include "iresearch/parser/constraints/list.hpp"
#include "iresearch/parser/expression/list.hpp"
#include "iresearch/parser/query_node.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/query_node/set_operation_node.hpp"
#include "iresearch/parser/query_node/update_query_node.hpp"
#include "iresearch/parser/query_node/delete_query_node.hpp"
#include "iresearch/parser/query_node/insert_query_node.hpp"
#include "iresearch/parser/query_node/merge_query_node.hpp"
#include "iresearch/parser/statement/list.hpp"
#include "iresearch/parser/tableref/list.hpp"
#include "iresearch/planner/expression/list.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_join.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/planner/query_node/bound_set_operation_node.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/transaction/transaction.hpp"

namespace duckdb {

template class std::unique_ptr<SQLStatement>;
template class std::unique_ptr<AlterStatement>;
template class std::unique_ptr<CopyStatement>;
template class std::unique_ptr<CreateStatement>;
template class std::unique_ptr<DeleteStatement>;
template class std::unique_ptr<DropStatement>;
template class std::unique_ptr<InsertStatement>;
template class std::unique_ptr<SelectStatement>;
template class std::unique_ptr<TransactionStatement>;
template class std::unique_ptr<UpdateStatement>;
template class std::unique_ptr<PrepareStatement>;
template class std::unique_ptr<ExecuteStatement>;
template class std::unique_ptr<VacuumStatement>;
template class std::unique_ptr<QueryNode>;
template class std::unique_ptr<SelectNode>;
template class std::unique_ptr<SetOperationNode>;
template class std::unique_ptr<UpdateQueryNode>;
template class std::unique_ptr<DeleteQueryNode>;
template class std::unique_ptr<InsertQueryNode>;
template class std::unique_ptr<MergeQueryNode>;
template class std::unique_ptr<ParsedExpression>;
template class std::unique_ptr<CaseExpression>;
template class std::unique_ptr<CastExpression>;
template class std::unique_ptr<ColumnRefExpression>;
template class std::unique_ptr<ComparisonExpression>;
template class std::unique_ptr<ConjunctionExpression>;
template class std::unique_ptr<ConstantExpression>;
template class std::unique_ptr<DefaultExpression>;
template class std::unique_ptr<FunctionExpression>;
template class std::unique_ptr<OperatorExpression>;
template class std::unique_ptr<ParameterExpression>;
template class std::unique_ptr<StarExpression>;
template class std::unique_ptr<SubqueryExpression>;
template class std::unique_ptr<WindowExpression>;
template class std::unique_ptr<Constraint>;
template class std::unique_ptr<NotNullConstraint>;
template class std::unique_ptr<CheckConstraint>;
template class std::unique_ptr<UniqueConstraint>;
template class std::unique_ptr<ForeignKeyConstraint>;
// template class unique_ptr<TableRef>;
template class std::unique_ptr<BaseTableRef>;
template class std::unique_ptr<JoinRef>;
template class std::unique_ptr<SubqueryRef>;
template class std::unique_ptr<TableFunctionRef>;
template class std::unique_ptr<Pipeline>;
template class std::unique_ptr<ColumnDataCollection>;
template class std::unique_ptr<PartitionedColumnData>;
template class std::unique_ptr<VacuumInfo>;

template class std::unique_ptr<Expression>;
template class std::unique_ptr<BoundQueryNode>;
template class std::unique_ptr<BoundSelectNode>;
template class std::unique_ptr<BoundSetOperationNode>;
template class std::unique_ptr<BoundAggregateExpression>;
template class std::unique_ptr<BoundCaseExpression>;
template class std::unique_ptr<BoundColumnRefExpression>;
template class std::unique_ptr<BoundConjunctionExpression>;
template class std::unique_ptr<BoundConstantExpression>;
template class std::unique_ptr<BoundDefaultExpression>;
template class std::unique_ptr<BoundFunctionExpression>;
template class std::unique_ptr<BoundOperatorExpression>;
template class std::unique_ptr<BoundParameterExpression>;
template class std::unique_ptr<BoundReferenceExpression>;
template class std::unique_ptr<BoundSubqueryExpression>;
template class std::unique_ptr<BoundWindowExpression>;

template class std::unique_ptr<CatalogEntry>;
template class std::unique_ptr<BindContext>;
template class std::unique_ptr<char[]>;
template class std::unique_ptr<QueryResult>;
template class std::unique_ptr<LogicalOperator>;
template class std::unique_ptr<PhysicalOperator>;
template class std::unique_ptr<OperatorState>;
template class std::unique_ptr<sel_t[]>;
template class std::unique_ptr<StringHeap>;
template class std::unique_ptr<GroupedAggregateHashTable>;
template class std::unique_ptr<TableRef>;
template class std::unique_ptr<Transaction>;
template class std::unique_ptr<uint64_t[]>;
template class std::unique_ptr<data_t[]>;
template class std::unique_ptr<Vector[]>;
template class std::unique_ptr<DataChunk>;
template class std::unique_ptr<JoinHashTable>;
template class std::unique_ptr<JoinHashTable::ScanStructure>;
template class std::unique_ptr<JoinHashTable::ProbeSpill>;
template class std::unique_ptr<data_ptr_t[]>;
template class std::unique_ptr<Rule>;
template class std::unique_ptr<LogicalFilter>;
template class std::unique_ptr<LogicalJoin>;
template class std::unique_ptr<LogicalComparisonJoin>;
template class std::unique_ptr<FilterInfo>;
template class std::unique_ptr<SingleJoinRelation>;
template class std::unique_ptr<Binder>;
template class std::unique_ptr<PrivateAllocatorData>;
template class std::unique_ptr<BaseStatistics>;

template class std::shared_ptr<Event>;
template class std::shared_ptr<Pipeline>;
template class std::shared_ptr<MetaPipeline>;
template class std::shared_ptr<ColumnDataAllocator>;
template class std::shared_ptr<PreparedStatementData>;
template class std::weak_ptr<Pipeline>;

} // namespace duckdb

#define INSTANTIATE_VECTOR(VECTOR_DEFINITION)                                                                          \
	template duckdb::VECTOR_DEFINITION::size_type duckdb::VECTOR_DEFINITION::size() const;                             \
	template duckdb::VECTOR_DEFINITION::const_reference duckdb::VECTOR_DEFINITION::operator[](                         \
	    duckdb::VECTOR_DEFINITION::size_type n) const;                                                                 \
	template duckdb::VECTOR_DEFINITION::reference duckdb::VECTOR_DEFINITION::operator[](                               \
	    duckdb::VECTOR_DEFINITION::size_type n);                                                                       \
	template duckdb::VECTOR_DEFINITION::const_reference duckdb::VECTOR_DEFINITION::back() const;                       \
	template duckdb::VECTOR_DEFINITION::reference duckdb::VECTOR_DEFINITION::back();                                   \
	template duckdb::VECTOR_DEFINITION::const_reference duckdb::VECTOR_DEFINITION::front() const;                      \
	template duckdb::VECTOR_DEFINITION::reference duckdb::VECTOR_DEFINITION::front();

INSTANTIATE_VECTOR(std::vector<duckdb::ColumnDefinition>)
INSTANTIATE_VECTOR(std::vector<duckdb::JoinCondition>)
INSTANTIATE_VECTOR(std::vector<duckdb::OrderByNode>)
INSTANTIATE_VECTOR(std::vector<duckdb::Expression *>)
INSTANTIATE_VECTOR(std::vector<duckdb::BoundParameterExpression *>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::Expression>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::DataChunk>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::SQLStatement>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::PhysicalOperator>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::LogicalOperator>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::Transaction>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::Rule>>)
INSTANTIATE_VECTOR(std::vector<std::shared_ptr<duckdb::Event>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::Pipeline>>)
INSTANTIATE_VECTOR(std::vector<std::shared_ptr<duckdb::Pipeline>>)
INSTANTIATE_VECTOR(std::vector<std::weak_ptr<duckdb::Pipeline>>)
INSTANTIATE_VECTOR(std::vector<std::shared_ptr<duckdb::MetaPipeline>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::JoinHashTable>>)
INSTANTIATE_VECTOR(std::vector<std::unique_ptr<duckdb::ColumnDataCollection>>)
INSTANTIATE_VECTOR(std::vector<std::shared_ptr<duckdb::ColumnDataAllocator>>)

template class std::vector<duckdb::ExpressionType>;
template class std::vector<uint64_t>;
template class std::vector<std::string>;
template class std::vector<duckdb::PhysicalType>;
template class std::vector<duckdb::Value>;
template class std::vector<int>;
template class std::vector<std::vector<duckdb::Expression *>>;
template class std::vector<duckdb::LogicalType>;

#if !defined(__clang__)
template struct std::atomic<uint64_t>;
#endif

template class std::bitset<STANDARD_VECTOR_SIZE>;
// template class duckdb::unordered_map<duckdb::PhysicalOperator *, duckdb::ProfilingNode *>;
template class std::stack<duckdb::PhysicalOperator *>;

/* -pedantic does not like this
#define INSTANTIATE_UNORDERED_MAP(MAP_DEFINITION)                                                                      \
    template MAP_DEFINITION::mapped_type &MAP_DEFINITION::operator[](MAP_DEFINITION::key_type &&k);                    \
    template MAP_DEFINITION::mapped_type &MAP_DEFINITION::operator[](const MAP_DEFINITION::key_type &k);

using catalog_map = duckdb::unordered_map<duckdb::string, duckdb::unique_ptr<duckdb::CatalogEntry>>;
INSTANTIATE_UNORDERED_MAP(catalog_map)
*/

// template class duckdb::unordered_map<duckdb::string, uint64_t>;
// template class duckdb::unordered_map<duckdb::string, duckdb::vector<duckdb::string>>;
// template class duckdb::unordered_map<duckdb::string, std::pair<uint64_t, duckdb::Expression *>>;
// template class duckdb::unordered_map<duckdb::string, duckdb::TableBinding>;
// template class duckdb::unordered_map<duckdb::string, duckdb::SelectStatement *>;
// template class duckdb::unordered_map<uint64_t, uint64_t>;

#endif
