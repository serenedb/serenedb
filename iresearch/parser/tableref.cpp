#include "iresearch/parser/tableref.hpp"

#include "iresearch/common/printer.hpp"
#include "iresearch/common/stack_depth.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>
#include "iresearch/common/to_string.hpp"

namespace duckdb {

string TableRef::AliasToString(const vector<Identifier> &column_name_alias) const {
	string result;
	if (!alias.empty()) {
		result += StringUtil::Format(" AS %s", SQLIdentifier(alias));
	}
	if (!column_name_alias.empty()) {
		D_ASSERT(!alias.empty());
		result += "(";
		for (idx_t i = 0; i < column_name_alias.size(); i++) {
			if (i > 0) {
				result += ", ";
			}
			result += SQLIdentifier(column_name_alias[i]);
		}
		result += ")";
	}
	return result;
}

string TableRef::SampleToString() const {
	if (!sample) {
		return {};
	}
	auto result = absl::StrCat(" TABLESAMPLE ", magic_enum::enum_name(sample->method), "(",
	                           sample->sample_size.ToString(), " ", sample->is_percentage ? "PERCENT" : "ROWS", ")");
	if (sample->seed.IsValid()) {
		absl::StrAppend(&result, "REPEATABLE (", sample->seed.GetIndex(), ")");
	}
	return result;
}

string TableRef::BaseToString(string result, const vector<Identifier> &column_name_alias) const {
	result += AliasToString(column_name_alias);
	result += SampleToString();
	return result;
}

bool TableRef::Equals(const TableRef &other) const {
	StackDepth::Check();
	return type == other.type && alias == other.alias && SampleOptions::Equals(sample.get(), other.sample.get());
}

void TableRef::CopyProperties(TableRef &target) const {
	D_ASSERT(type == target.type);
	target.alias = alias;
	target.query_location = query_location;
	target.sample = sample ? sample->Copy() : nullptr;
	target.external_dependency = external_dependency;
}

bool TableRef::Equals(const unique_ptr<TableRef> &left, const unique_ptr<TableRef> &right) {
	if (left.get() == right.get()) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	return left->Equals(*right);
}

} // namespace duckdb
