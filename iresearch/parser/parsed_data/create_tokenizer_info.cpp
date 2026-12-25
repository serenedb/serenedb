#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"

#include <absl/container/inlined_vector.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <iterator>

namespace duckdb {

CreateTokenizerInfo::CreateTokenizerInfo() : CreateInfo(CatalogType::TOKENIZER_ENTRY) {
}

std::unique_ptr<CreateInfo> CreateTokenizerInfo::Copy() const {
	auto result = std::make_unique<CreateTokenizerInfo>();
	CopyProperties(*result);
	result->features = features;
	result->config = config;
	result->definition = definition;
	if (parsed_definition) {
		result->parsed_definition = parsed_definition->Copy();
	}
	for (auto &entry : parsed_options) {
		result->parsed_options[entry.first] = entry.second->Copy();
	}
	result->options = options;
	return std::move(result);
}

std::string CreateTokenizerInfo::ToString() const {
	absl::InlinedVector<std::string_view, std::size(TOKENIZER_FEATURES)> flags;
	for (auto &feature : TOKENIZER_FEATURES) {
		if (features & feature.bit) {
			flags.push_back(feature.name);
		}
	}
	return absl::StrCat("CREATE TEXT SEARCH DICTIONARY ",
	                    on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                    QualifiedNameToString(), " AS ", definition, flags.empty() ? "" : " WITH (",
	                    absl::StrJoin(flags, ", "), flags.empty() ? "" : ")", ";");
}

} // namespace duckdb
