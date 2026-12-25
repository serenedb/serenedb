#include "iresearch/parser/parsed_data/create_sequence_info.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

CreateSequenceInfo::CreateSequenceInfo()
    : CreateInfo(CatalogType::SEQUENCE_ENTRY, Identifier::InvalidSchema()), usage_count(0), increment(1), min_value(1),
      max_value(std::numeric_limits<int64_t>::max()), start_value(1), cycle(false), cache(1) {
}

std::unique_ptr<CreateInfo> CreateSequenceInfo::Copy() const {
	auto result = std::make_unique<CreateSequenceInfo>();
	CopyProperties(*result);
	result->usage_count = usage_count;
	result->increment = increment;
	result->min_value = min_value;
	result->max_value = max_value;
	result->start_value = start_value;
	result->cycle = cycle;
	result->cache = cache;
	result->last_value = last_value;
	result->recorded_start = recorded_start;
	result->owned_by = owned_by;
	result->owner_column = owner_column;
	result->serial = serial;
	return std::move(result);
}

std::string CreateSequenceInfo::ToString() const {
	const bool has_cache = cache != 1;
	return absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                    temporary ? " TEMPORARY" : "", " SEQUENCE ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS " : "",
	                    QualifiedNameToString(), " INCREMENT BY ", increment, " MINVALUE ", min_value, " MAXVALUE ",
	                    max_value, " START ", start_value, has_cache ? absl::StrCat(" CACHE ", cache) : "",
	                    cycle ? " CYCLE" : " NO CYCLE",
	                    owned_by.empty() ? "" : absl::StrCat(" OWNED BY ", IdentifierPathToSQL(owned_by)),
	                    ";");
}

} // namespace duckdb
