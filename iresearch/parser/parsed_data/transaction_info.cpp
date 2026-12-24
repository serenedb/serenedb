#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include <absl/strings/str_cat.h>
#include <magic_enum/magic_enum.hpp>

namespace duckdb {

TransactionInfo::TransactionInfo() : ParseInfo(TYPE) {
}

TransactionInfo::TransactionInfo(TransactionType type, TransactionInvalidationPolicy invalidation_policy,
                                 bool auto_rollback)
    : ParseInfo(TYPE), type(type), modifier(TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER),
      invalidation_policy(invalidation_policy), auto_rollback(auto_rollback) {
}

std::string TransactionInfo::ToString() const {
	const auto statement = [&]() -> std::string_view {
		switch (type) {
		case TransactionType::BEGIN_TRANSACTION:
			return start ? "START TRANSACTION" : "BEGIN";
		case TransactionType::COMMIT:
			return "COMMIT";
		case TransactionType::ROLLBACK:
			return "ROLLBACK";
		default: {
			throw InternalException("ToString for TransactionStatement with type: %s not implemented",
			                        magic_enum::enum_name(type));
		}
		}
	}();
	const auto access_mode = [&]() -> std::string_view {
		switch (modifier) {
		case TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER:
			return {};
		case TransactionModifierType::TRANSACTION_READ_ONLY:
			return " READ ONLY";
		case TransactionModifierType::TRANSACTION_READ_WRITE:
			return " READ WRITE";
		default:
			throw InternalException("ToString for TransactionStatement with modifier type: %s not implemented",
			                        magic_enum::enum_name(modifier));
		}
	}();
	return absl::StrCat(statement, access_mode, chain ? " AND CHAIN" : "", ";");
}

std::unique_ptr<TransactionInfo> TransactionInfo::Copy() const {
	auto result = std::make_unique<TransactionInfo>(type);
	result->modifier = modifier;
	result->invalidation_policy = invalidation_policy;
	result->auto_rollback = auto_rollback;
	result->isolation_level = isolation_level;
	result->start = start;
	result->chain = chain;
	return result;
}

} // namespace duckdb
