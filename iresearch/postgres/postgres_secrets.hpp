//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/secret/secret_manager.hpp"

#include <absl/base/attributes.h>

namespace duckdb {

struct PostgresSecrets {
	static const std::vector<std::string> &ConnectionOptionNames();
	static const identifier_set_t &RedactedOptionNames();

	static std::string_view ResolveAlias(std::string_view input_name ABSL_ATTRIBUTE_LIFETIME_BOUND);

	static SecretType CreateType();

	static SecretType CreateRdsType();

	static std::unique_ptr<BaseSecret> CreateFunction(ClientContext &context, CreateSecretInput &input);

	static void SetSecretParameters(CreateSecretFunction &function);
};

} // namespace duckdb
