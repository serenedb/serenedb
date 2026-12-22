#include "server/remote/iceberg/planning/planner.hpp"

#include "server/remote/iceberg/logging.hpp"
#include "server/planner/operator/operator.hpp"
#include "iresearch/utils/log/logger.hpp"
#include "server/formats/multi_file/data.hpp"
#include "server/formats/multi_file/states.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/function/binder.hpp"
#include "server/planner/operator/filter.hpp"
#include "server/catalog/entry/scalar_function.hpp"
#include "server/remote/iceberg/metadata/column_definition.hpp"
#include "server/remote/iceberg/catalog/table.hpp"
#include "server/remote/iceberg/planning/multi_file_list.hpp"
#include "server/remote/iceberg/planning/multi_file_reader.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/expression/subquery.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/operator/visitor.hpp"

namespace duckdb {

void IcebergPlannerRoutine::VisitOperator(LogicalOperator &op) {
	StackDepth::Check();
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		VisitScan(op);
	}
	// Post-bind runs before subqueries are lowered into operator children.
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](std::unique_ptr<Expression> *expression) {
		ExpressionIterator::VisitExpression<BoundSubqueryExpression>(**expression,
		                                                             [&](const BoundSubqueryExpression &subquery) {
			                                                             if (subquery.Subquery().plan) {
				                                                             VisitOperator(*subquery.Subquery().plan);
			                                                             }
		                                                             });
	});
	for (auto &child : op.children) {
		VisitOperator(*child);
	}
}

void IcebergPlannerRoutine::VisitScan(LogicalOperator &op) {
	auto &get = op.Cast<LogicalGet>();
	// Identify our iceberg scan by the multi file reader it installs, not by
	// function name alone. Other extensions might create their own
	// iceberg_scan function or overload ours, so we cannot just depend on
	// the name. We avoid dynamic_cast here because it does not behave
	// reliably across the extension linking boundary; instead the function
	// pointer uniquely identifies our scan, which guarantees the bind data
	// and file list are the iceberg types we expect.
	if (get.function.GetName() != "iceberg_scan" ||
	    get.function.get_multi_file_reader != IcebergMultiFileReader::CreateInstance || !get.bind_data) {
		return;
	}
	auto &mfbd = get.bind_data->Cast<MultiFileBindData>();
	if (!mfbd.file_list) {
		return;
	}
	auto &iceberg_list = mfbd.file_list->Cast<IcebergMultiFileList>();
	// Server scan tasks provide the partition and delete-file metadata needed by writes.
	// Real inherited sequence numbers still require manifest-based planning.
	for (auto &column_id : get.GetColumnIds()) {
		if (column_id.IsVirtualColumn() && column_id.GetPrimaryIndex() == COLUMN_IDENTIFIER_ROW_ID) {
			iceberg_list.GetScanPlanner().RequireRowIds();
		}
		if (column_id.IsVirtualColumn() &&
		    column_id.GetPrimaryIndex() == IcebergMultiFileReader::COLUMN_IDENTIFIER_LAST_SEQUENCE_NUMBER) {
			iceberg_list.GetScanPlanner().DisableServerSidePlanning();
			break;
		}
	}
}

void IcebergPlanner::PostBind(PlannerPassInput &input, BoundStatement &statement) {
	if (statement.plan) {
		IcebergPlannerRoutine routine;
		routine.VisitOperator(*statement.plan);
	}
}

} // namespace duckdb
