#pragma once

#include <string>

#include "iresearch/main/client_context.hpp"
#include "iresearch/optimizer/optimizer_extension.hpp"

#include "iresearch/database_connector/query/query_writer.hpp"

namespace dbconnector {
namespace optimizer {

using should_push_aggregate_t = bool (*)(duckdb::ClientContext &context, duckdb::LogicalAggregate &aggr);

class AggregateOptimizer {
public:
	struct Config {
		bool enabled = false;
		char identifier_quote = '"';
		query::QuoteEscapeStyle escape_style = query::QuoteEscapeStyle::DOUBLE_QUOTE;
		std::string table_scan_name;
		should_push_aggregate_t should_push_aggregate = nullptr;
	};
};

} // namespace optimizer
} // namespace dbconnector
