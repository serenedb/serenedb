//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast/variant/variant_json_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/json_document.hpp"
#include <optional>
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/timestamp_tz_text.hpp"
#include "iresearch/common/types/variant.hpp"
#include "iresearch/common/types/variant_iterator.hpp"

namespace duckdb {

class VariantJSONWriter {
public:
	explicit VariantJSONWriter(optional_ptr<ClientContext> context = nullptr);

	std::optional<string_t> Write(const UnifiedVariantVectorData &variant, idx_t row, uint32_t values_idx,
	                         StringHeap &target, std::string &error);
	std::optional<string_t> WriteText(const VariantNode &variant, StringHeap &target, std::string &error);

	JSONStringWriter &Writer() {
		return writer;
	}
	const TimestampTzZone *Zone();
	char *ScalarBuffer(idx_t size);
	std::vector<std::pair<std::string_view, uint32_t>> &UnifiedMembers(idx_t depth);
	std::vector<VariantObjectEntry> &NodeMembers(idx_t depth);

private:
	template <class VISIT>
	std::optional<string_t> Into(StringHeap &target, idx_t blob_size, std::string &error, VISIT &&visit);

private:
	JSONStringWriter writer;
	optional_ptr<ClientContext> context;
	std::shared_ptr<const TimestampTzZone> zone;
	std::vector<char> scalar_buffer;
	std::vector<std::unique_ptr<std::vector<std::pair<std::string_view, uint32_t>>>> unified_members;
	std::vector<std::unique_ptr<std::vector<VariantObjectEntry>>> node_members;
};

} // namespace duckdb
