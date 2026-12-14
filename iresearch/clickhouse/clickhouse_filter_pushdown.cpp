#include "iresearch/duckdb.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/planner/filter/expression_filter.hpp"
#include "iresearch/planner/filter/table_filter_functions.hpp"

#include "iresearch/database_connector/query/query_writer.hpp"
#include "iresearch/database_connector/table_scan/filter_pushdown.hpp"

#include "iresearch/clickhouse/clickhouse_filter_pushdown.hpp"
#include "iresearch/clickhouse/clickhouse_scanner.hpp"

namespace duckdb {

std::string ClickHouseFilterPushdown::TransformFilters(const std::vector<column_t> &column_ids,
                                                  optional_ptr<TableFilterSet> filters,
                                                  const ClickHouseBindData &bind_data, std::vector<idx_t> &inexact_filters) {
	if (!filters || !filters->HasFilters()) {
		return {};
	}
	// Backslash escaping: CH treats backslash as an escape inside both `...`
	// and '...'; BLOBs render as unhex('HEX').
	auto config = dbconnector::table_scan::FilterPushdown::CreateConfig(
	    '`', '\'', dbconnector::query::QuoteEscapeStyle::BACKSLASH, dbconnector::query::Dialect::ClickHouse, "unhex('",
	    ")");
	std::string result;
	for (auto &entry : *filters) {
		auto column_id = column_ids[entry.GetIndex()];
		auto &filter = entry.Filter();
		std::string filter_text;

		// Keep the filter local (do not push) when:
		//  - virtual column (rowid; checked FIRST -- its column_id is out of bounds
		//    for the per-column metadata), or
		//  - ColumnPushdownUnsafe: the column's type makes a remote comparison
		//    diverge from DuckDB's (NaN floats, timezone-parsed timestamps, Enum/IP
		//    text, decimal) -- pushing could wrongly EXCLUDE rows the local re-check
		//    can't recover -- or the column is stringified (surfaced as VARCHAR via
		//    toString()): the shared renderer quotes the bare column, so it cannot
		//    inject toString().
		if (!IsVirtualColumn(column_id) && !bind_data.ColumnPushdownUnsafe(column_id)) {
			filter_text = dbconnector::table_scan::FilterPushdown::TransformFilter(config, bind_data.names[column_id],
			                                                                       filter, column_id);
		}

		if (filter_text.empty()) {
			// The remote WHERE misses this required filter, and the optimizer erased
			// it from the plan believing the scan applies it -- the scan must
			// re-apply it locally or rows leak through unfiltered.
			if (!ExpressionFilter::IsOptionalFilter(filter)) {
				inexact_filters.push_back(entry.GetIndex());
			}
			continue;
		}
		absl::StrAppend(&result, result.empty() ? "" : " AND ", filter_text);
	}
	return result;
}

} // namespace duckdb
