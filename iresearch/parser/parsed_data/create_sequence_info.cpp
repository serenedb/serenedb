#include "iresearch/parser/parsed_data/create_sequence_info.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CreateSequenceInfo::CreateSequenceInfo()
    : CreateInfo(CatalogType::SEQUENCE_ENTRY, Identifier::InvalidSchema()), usage_count(0), increment(1), min_value(1),
      max_value(NumericLimits<int64_t>::Maximum()), start_value(1), cycle(false), cache(1) {
}

unique_ptr<CreateInfo> CreateSequenceInfo::Copy() const {
	auto result = make_uniq<CreateSequenceInfo>();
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

string CreateSequenceInfo::ToString() const {
	auto result = absl::StrCat("CREATE", on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT ? " OR REPLACE" : "",
	                           temporary ? " TEMPORARY" : "", " SEQUENCE ",
	                           on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? " IF NOT EXISTS " : "",
	                           QualifiedNameToString(), " INCREMENT BY ", increment, " MINVALUE ", min_value,
	                           " MAXVALUE ", max_value, " START ", start_value);
	if (cache != 1) {
		absl::StrAppend(&result, " CACHE ", cache);
	}
	absl::StrAppend(&result, " ", cycle ? "CYCLE" : "NO CYCLE", ";");
	return result;
}

} // namespace duckdb
