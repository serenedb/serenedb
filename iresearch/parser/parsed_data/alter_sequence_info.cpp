#include "iresearch/parser/parsed_data/alter_sequence_info.hpp"
#include <absl/strings/str_cat.h>

namespace duckdb {

AlterSequenceInfo::AlterSequenceInfo(AlterSequenceType type)
    : AlterInfo(AlterType::ALTER_SEQUENCE), alter_sequence_type(type) {
}

AlterSequenceInfo::AlterSequenceInfo(AlterSequenceType type, const AlterEntryData &data)
    : AlterInfo(AlterType::ALTER_SEQUENCE, data.GetQualifiedName(), data.if_not_found), alter_sequence_type(type) {
}

AlterSequenceInfo::~AlterSequenceInfo() {
}

CatalogType AlterSequenceInfo::GetCatalogType() const {
	return CatalogType::SEQUENCE_ENTRY;
}

RestartSequenceInfo::RestartSequenceInfo() : AlterSequenceInfo(AlterSequenceType::RESTART_SEQUENCE) {
}

RestartSequenceInfo::RestartSequenceInfo(const AlterEntryData &data, std::optional<int64_t> restart_with_p)
    : AlterSequenceInfo(AlterSequenceType::RESTART_SEQUENCE, data), restart_with(restart_with_p) {
}

std::unique_ptr<AlterInfo> RestartSequenceInfo::Copy() const {
	auto result = std::make_unique<RestartSequenceInfo>(GetAlterEntryData(), restart_with);
	result->usage_count = usage_count;
	return std::move(result);
}

std::string RestartSequenceInfo::ToString() const {
	const auto name = GetQualifiedName().ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
	if (!restart_with) {
		return absl::StrCat("ALTER SEQUENCE ", name, " RESTART;");
	}
	return absl::StrCat("ALTER SEQUENCE ", name, " RESTART WITH ", *restart_with, ";");
}

} // namespace duckdb
