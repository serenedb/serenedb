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
#include "iresearch/common/types/variant.hpp"
#include "iresearch/common/types/variant_iterator.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/formats/value_text.hpp"

namespace duckdb {

class VariantJSONWriter {
public:
	explicit VariantJSONWriter(optional_ptr<ClientContext> context = nullptr);
	~VariantJSONWriter();

	std::optional<string_t> Write(const UnifiedVariantVectorData &variant, idx_t row, uint32_t values_idx,
	                         StringHeap &target, std::string &error);
	std::optional<string_t> WriteText(const VariantNode &variant, StringHeap &target, std::string &error);

	JSONStringWriter &Writer() {
		return writer;
	}
	void WriteScalar(LogicalTypeId id, uint8_t width, uint8_t scale, const void *value, bool text);
	char *ScalarBuffer(idx_t size);
	std::vector<std::pair<std::string_view, uint32_t>> &UnifiedMembers(idx_t depth);
	std::vector<VariantObjectEntry> &NodeMembers(idx_t depth);

private:
	struct ScalarText {
		UnifiedVectorFormat format;
		ValueTextColumn value_text;
		TextColumn column;
	};

	template <class VISIT>
	std::optional<string_t> Into(StringHeap &target, idx_t blob_size, std::string &error, VISIT &&visit);

private:
	JSONStringWriter writer;
	optional_ptr<ClientContext> context;
	std::shared_ptr<const TimestampTzZone> zone;
	std::unique_ptr<ScalarText> scalars[256];
	irs::containers::NodeHashMap<uint32_t, std::unique_ptr<ScalarText>> decimals;
	std::vector<char> scalar_buffer;
	std::vector<std::unique_ptr<std::vector<std::pair<std::string_view, uint32_t>>>> unified_members;
	std::vector<std::unique_ptr<std::vector<VariantObjectEntry>>> node_members;
};

} // namespace duckdb
