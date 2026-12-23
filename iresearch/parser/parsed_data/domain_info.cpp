#include "iresearch/parser/parsed_data/domain_info.hpp"

namespace duckdb {

bool DomainInfo::IsNotNull() const {
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			return true;
		}
	}
	return false;
}

void DomainInfo::MarkStored() {
	if (default_value) {
		default_value->MarkStored();
	}
	for (auto &constraint : constraints) {
		constraint->MarkStored();
	}
}

std::unique_ptr<DomainInfo> DomainInfo::Copy() const {
	auto result = std::make_unique<DomainInfo>();
	result->default_value = default_value ? default_value->Copy() : nullptr;
	result->base_domain_oid = base_domain_oid;
	for (auto &constraint : constraints) {
		result->constraints.push_back(constraint->Copy());
	}
	return result;
}

} // namespace duckdb
