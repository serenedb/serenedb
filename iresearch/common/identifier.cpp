#include "iresearch/common/identifier.hpp"

#include "iresearch/common/types/uuid.hpp"

namespace duckdb {

Identifier GenerateInternalName(const char *prefix) {
	return Identifier(absl::StrCat(prefix, UUID::ToString(UUID::GenerateRandomUUID())));
}

std::vector<idx_t> NameUnion::Add(std::span<const Identifier> names) {
	std::vector<idx_t> result(names.size(), DConstants::INVALID_INDEX);
	std::vector<bool> taken(_names.size());
	for (const auto pass : NamePasses(NameCase::Any)) {
		for (idx_t i = 0; i < names.size(); i++) {
			const auto candidates = _positions.find(names[i]);
			if (result[i] != DConstants::INVALID_INDEX || candidates == _positions.end()) {
				continue;
			}
			for (const auto position : candidates->second) {
				if (!taken[position] && SameName(_names[position], names[i], pass)) {
					taken[position] = true;
					result[i] = position;
					break;
				}
			}
		}
	}
	for (idx_t i = 0; i < names.size(); i++) {
		if (result[i] == DConstants::INVALID_INDEX) {
			result[i] = _names.size();
			_positions[names[i]].push_back(result[i]);
			_names.push_back(names[i]);
		}
	}
	return result;
}

} // namespace duckdb
