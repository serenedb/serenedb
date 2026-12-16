#include "iresearch/parser/parsed_data/extra_drop_info.hpp"

namespace duckdb {

ExtraDropTriggerInfo::ExtraDropTriggerInfo() : ExtraDropInfo(ExtraDropInfoType::TRIGGER_INFO) {
}

ExtraDropTriggerInfo::ExtraDropTriggerInfo(const ExtraDropTriggerInfo &info)
    : ExtraDropInfo(ExtraDropInfoType::TRIGGER_INFO), base_table(info.base_table ? info.base_table->Copy() : nullptr) {
}

std::unique_ptr<ExtraDropInfo> ExtraDropTriggerInfo::Copy() const {
	return std::make_unique<ExtraDropTriggerInfo>(*this);
}

ExtraDropSecretInfo::ExtraDropSecretInfo() : ExtraDropInfo(ExtraDropInfoType::SECRET_INFO) {
}

ExtraDropSecretInfo::ExtraDropSecretInfo(const ExtraDropSecretInfo &info)
    : ExtraDropInfo(ExtraDropInfoType::SECRET_INFO) {
	persist_mode = info.persist_mode;
	secret_storage = info.secret_storage;
}

std::unique_ptr<ExtraDropInfo> ExtraDropSecretInfo::Copy() const {
	return std::move(std::make_unique<ExtraDropSecretInfo>(*this));
}

ExtraDropDiscardInfo::ExtraDropDiscardInfo() : ExtraDropInfo(ExtraDropInfoType::DISCARD_INFO) {
}

ExtraDropDiscardInfo::ExtraDropDiscardInfo(DiscardTarget target)
    : ExtraDropInfo(ExtraDropInfoType::DISCARD_INFO), target(target) {
}

std::unique_ptr<ExtraDropInfo> ExtraDropDiscardInfo::Copy() const {
	return std::make_unique<ExtraDropDiscardInfo>(target);
}

} // namespace duckdb
