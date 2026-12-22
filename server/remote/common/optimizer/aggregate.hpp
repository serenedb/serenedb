#pragma once

#include <string>

#include "server/session/client_context.hpp"
#include "server/optimizer/pass.hpp"

#include "server/remote/common/query/writer.hpp"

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
