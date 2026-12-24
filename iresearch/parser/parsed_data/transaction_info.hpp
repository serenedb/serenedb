//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/transaction_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/parse_info.hpp"

#include <magic_enum/magic_enum.hpp>

namespace duckdb {

enum class TransactionType : uint8_t { INVALID, BEGIN_TRANSACTION, COMMIT, ROLLBACK };

enum class TransactionModifierType : uint8_t {
	TRANSACTION_DEFAULT_MODIFIER,
	TRANSACTION_READ_ONLY,
	TRANSACTION_READ_WRITE
};

enum class TransactionIsolationLevel : uint8_t {
	TRANSACTION_DEFAULT_ISOLATION,
	READ_UNCOMMITTED,
	READ_COMMITTED,
	REPEATABLE_READ,
	SERIALIZABLE
};

enum class TransactionInvalidationPolicy : uint8_t {
	STANDARD_POLICY,
	SYNTACTIC_ERRORS_DO_NOT_INVALIDATE,
	ALL_ERRORS_INVALIDATE_TRANSACTION
};

struct TransactionInfo : public ParseInfo {
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::TRANSACTION_INFO;

public:
	explicit TransactionInfo(
	    TransactionType type,
	    TransactionInvalidationPolicy invalidation_policy = TransactionInvalidationPolicy::STANDARD_POLICY,
	    bool auto_rollback = false);

	//! The type of transaction statement
	TransactionType type;
	//! Whether or not a transaction can make modifications to the database
	TransactionModifierType modifier;
	//! Which types of exceptions invalidate the database
	TransactionInvalidationPolicy invalidation_policy;
	//! If transaction fails, automatically do a ROLLBACK;
	bool auto_rollback;
	//! Isolation level from BEGIN/START TRANSACTION ISOLATION LEVEL
	TransactionIsolationLevel isolation_level = TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION;
	bool start = false;
	bool chain = false;

public:
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<ParseInfo> Deserialize(Deserializer &deserializer);

	std::string ToString() const;
	std::unique_ptr<TransactionInfo> Copy() const;

private:
	TransactionInfo();
};

} // namespace duckdb

namespace magic_enum {

template <>
constexpr customize::customize_t
customize::enum_name<duckdb::TransactionIsolationLevel>(duckdb::TransactionIsolationLevel value) noexcept {
	switch (value) {
	case duckdb::TransactionIsolationLevel::READ_UNCOMMITTED:
		return "read uncommitted";
	case duckdb::TransactionIsolationLevel::READ_COMMITTED:
		return "read committed";
	case duckdb::TransactionIsolationLevel::REPEATABLE_READ:
		return "repeatable read";
	case duckdb::TransactionIsolationLevel::SERIALIZABLE:
		return "serializable";
	default:
		return default_tag;
	}
}

} // namespace magic_enum
