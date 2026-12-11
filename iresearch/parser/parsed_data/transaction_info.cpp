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

string TransactionInfo::ToString() const {
	std::string_view statement;
	switch (type) {
	case TransactionType::BEGIN_TRANSACTION:
		statement = "BEGIN";
		break;
	case TransactionType::COMMIT:
		statement = "COMMIT";
		break;
	case TransactionType::ROLLBACK:
		statement = "ROLLBACK";
		break;
	default: {
		throw InternalException("ToString for TransactionStatement with type: %s not implemented",
		                        magic_enum::enum_name(type));
	}
	}
	std::string_view access_mode;
	switch (modifier) {
	case TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER:
		break;
	case TransactionModifierType::TRANSACTION_READ_ONLY:
		access_mode = " READ ONLY";
		break;
	case TransactionModifierType::TRANSACTION_READ_WRITE:
		access_mode = " READ WRITE";
		break;
	default:
		throw InternalException("ToString for TransactionStatement with modifier type: %s not implemented",
		                        magic_enum::enum_name(modifier));
	}
	return absl::StrCat(statement, access_mode, ";");
}

unique_ptr<TransactionInfo> TransactionInfo::Copy() const {
	auto result = make_uniq<TransactionInfo>(type);
	result->modifier = modifier;
	result->invalidation_policy = invalidation_policy;
	result->auto_rollback = auto_rollback;
	result->isolation_level = isolation_level;
	return result;
}

} // namespace duckdb
