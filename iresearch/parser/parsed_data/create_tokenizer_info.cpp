#include "iresearch/parser/parsed_data/create_tokenizer_info.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

CreateTokenizerInfo::CreateTokenizerInfo() : CreateInfo(CatalogType::TOKENIZER_ENTRY) {
}

unique_ptr<CreateInfo> CreateTokenizerInfo::Copy() const {
	auto result = make_uniq<CreateTokenizerInfo>();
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

string CreateTokenizerInfo::ToString() const {
	auto result = absl::StrCat("CREATE TEXT SEARCH DICTIONARY ",
	                           on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT ? "IF NOT EXISTS " : "",
	                           QualifiedNameToString(), " AS ", definition);
	string flags;
	for (auto &feature : TOKENIZER_FEATURES) {
		if (features & feature.bit) {
			absl::StrAppend(&flags, flags.empty() ? "" : ", ", feature.name);
		}
	}
	if (!flags.empty()) {
		absl::StrAppend(&result, " WITH (", flags, ")");
	}
	result += ";";
	return result;
}

} // namespace duckdb
