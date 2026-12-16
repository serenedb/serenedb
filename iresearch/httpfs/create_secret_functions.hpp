#pragma once

#include "iresearch/duckdb.hpp"

namespace duckdb {
struct CreateSecretInput;
class S3AuthParams;
class CreateSecretFunction;
class BaseSecret;
struct SecretEntry;
class BuiltinFunctions;

struct CreateS3SecretFunctions {
public:
	//! Register all CreateSecretFunctions
	static void Register(BuiltinFunctions &loader);

	//! Secret refreshing mechanisms
	static CreateSecretInput GenerateRefreshSecretInfo(const SecretEntry &secret_entry, Value &refresh_info);
	static bool TryRefreshS3Secret(ClientContext &context, const SecretEntry &secret_to_refresh);

protected:
	//! Internal function to create BaseSecret from S3AuthParams
	static std::unique_ptr<BaseSecret> CreateSecretFunctionInternal(ClientContext &context, CreateSecretInput &input);

	//! Function for the "settings" provider: creates secret from current duckdb settings
	static std::unique_ptr<BaseSecret> CreateS3SecretFromSettings(ClientContext &context, CreateSecretInput &input);
	//! Function for the "config" provider: creates secret from parameters passed by user
	static std::unique_ptr<BaseSecret> CreateS3SecretFromConfig(ClientContext &context, CreateSecretInput &input);

	//! Helper function to set named params of secret function
	static void SetBaseNamedParams(CreateSecretFunction &function, std::string &type);
	//! Helper function to create secret types s3/r2/gcs
	static void RegisterCreateSecretFunction(BuiltinFunctions &loader, std::string type);
};

struct CreateBearerTokenFunctions {
public:
	//! Register all CreateSecretFunctions
	static void Register(BuiltinFunctions &loader);

protected:
	//! Internal function to create bearer token
	static std::unique_ptr<BaseSecret> CreateSecretFunctionInternal(ClientContext &context, CreateSecretInput &input,
	                                                           const std::string &token);
	//! Function for the "config" provider: creates secret from parameters passed by user
	static std::unique_ptr<BaseSecret> CreateBearerSecretFromConfig(ClientContext &context, CreateSecretInput &input);
	//! Function for the "config" provider: creates secret from parameters passed by user
	static std::unique_ptr<BaseSecret> CreateHuggingFaceSecretFromCredentialChain(ClientContext &context,
	                                                                         CreateSecretInput &input);

public:
	static constexpr const char *HUGGINGFACE_TYPE = "huggingface";
};

} // namespace duckdb
