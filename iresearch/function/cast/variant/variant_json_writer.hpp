//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/cast/variant/variant_json_writer.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/json_document.hpp"
#include "iresearch/common/optional.hpp"
#include "iresearch/common/optional_ptr.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/common/types/variant.hpp"
#include "iresearch/common/types/variant_iterator.hpp"
#include "iresearch/common/unordered_map.hpp"
#include "iresearch/formats/value_text.hpp"

namespace duckdb {

class VariantJSONWriter {
public:
	explicit VariantJSONWriter(optional_ptr<ClientContext> context = nullptr);
	~VariantJSONWriter();

	optional<string_t> Write(const UnifiedVariantVectorData &variant, idx_t row, uint32_t values_idx,
	                         StringHeap &target, string &error);
	optional<string_t> WriteText(const VariantNode &variant, StringHeap &target, string &error);

	JSONStringWriter &Writer() {
		return writer;
	}
	void WriteScalar(LogicalTypeId id, uint8_t width, uint8_t scale, const void *value, bool text);
	char *ScalarBuffer(idx_t size);
	vector<std::pair<std::string_view, uint32_t>> &UnifiedMembers(idx_t depth);
	vector<VariantObjectEntry> &NodeMembers(idx_t depth);

private:
	struct ScalarText {
		UnifiedVectorFormat format;
		ValueTextColumn value_text;
		TextColumn column;
	};

	template <class VISIT>
	optional<string_t> Into(StringHeap &target, idx_t blob_size, string &error, VISIT &&visit);

private:
	JSONStringWriter writer;
	optional_ptr<ClientContext> context;
	shared_ptr<const TimestampTzZone> zone;
	unique_ptr<ScalarText> scalars[256];
	unordered_map<uint32_t, unique_ptr<ScalarText>> decimals;
	vector<char> scalar_buffer;
	vector<unique_ptr<vector<std::pair<std::string_view, uint32_t>>>> unified_members;
	vector<unique_ptr<vector<VariantObjectEntry>>> node_members;
};

} // namespace duckdb
