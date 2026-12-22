//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_tokenizer_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/function/named_parameter_map.hpp"
#include "server/parser/parsed_data/create_info.hpp"
#include "server/parser/parsed_expression.hpp"

#include <string_view>

namespace duckdb {

struct TokenizerFeature {
	uint64_t bit;
	std::string_view name;
};

inline constexpr TokenizerFeature TOKENIZER_FEATURES[] = {
    {1U << 0, "frequency"},
    {1U << 1, "position"},
    {1U << 2, "offset"},
    {1U << 4, "norm"},
};

struct CreateTokenizerInfo : public CreateInfo {
	CreateTokenizerInfo();

	uint64_t features = 0;
	std::string config;
	std::string definition;
	std::unique_ptr<ParsedExpression> parsed_definition;
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> parsed_options;
	named_parameter_map_t options;

public:
	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};

} // namespace duckdb
