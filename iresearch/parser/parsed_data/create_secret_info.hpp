//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_secret_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/main/secret/secret.hpp"
#include "iresearch/parser/parsed_data/parse_info.hpp"
#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/common/named_parameter_map.hpp"

#include "iresearch/common/identifier.hpp"
namespace duckdb {

struct CreateSecretInfo : public CreateInfo { // NOLINT: work-around bug in clang-tidy
public:
	static constexpr const ParseInfoType TYPE = ParseInfoType::CREATE_SECRET_INFO;

public:
	explicit CreateSecretInfo(OnCreateConflict on_conflict, SecretPersistType persist_type);
	~CreateSecretInfo() override;

	//! Whether the secret can be persisted
	SecretPersistType persist_type;
	//! The type of secret
	std::unique_ptr<ParsedExpression> type;
	//! Which storage to use (empty for default)
	Identifier storage_type;
	//! (optionally) the provider of the secret credentials
	std::unique_ptr<ParsedExpression> provider;
	//! (optionally) the name of the secret
	const Identifier &GetSecretName() const {
		return qualified_name.Name();
	}
	void SetSecretName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	//! (optionally) the scope of the secret
	std::unique_ptr<ParsedExpression> scope;
	//! Named parameter list (if any)
	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options;

	std::unique_ptr<CreateInfo> Copy() const override;
	std::string ToString() const override;
};
} // namespace duckdb
