#pragma once

#include <absl/synchronization/mutex.h>
#include "iresearch/common/optional_idx.hpp"
#include <memory>
#include <string>

#include <cstdint>
#include <exception>
#include <optional>
#include <string_view>

namespace duckdb {

struct AWSCredentials {
	std::string access_key_id;
	std::string secret_access_key;
	std::string session_token;
	optional_idx expiration;
};

class AWSCredentialChain {
public:
	static constexpr int64_t REFRESH_BEFORE_SECONDS = 5 * 60;
	static constexpr int64_t RETRY_AFTER_SECONDS = 10;

	static AWSCredentialChain &Get();

	std::shared_ptr<const AWSCredentials> Current();

	static std::optional<AWSCredentials> Environment();
	static std::optional<AWSCredentials> ParseJSON(std::string_view json);
	static std::optional<AWSCredentials> ParseAssumeRoleXML(std::string_view xml);
	static optional_idx ParseExpiration(std::string_view time);

private:
	enum class Source : uint8_t { UNKNOWN, NONE, STATIC, WEB_IDENTITY, CONTAINER, INSTANCE };

	static Source Detect();
	static AWSCredentials Fetch(Source source);

	absl::Mutex lock;
	Source source = Source::UNKNOWN;
	std::shared_ptr<const AWSCredentials> current;
	bool refreshing = false;
	int64_t retry_at = 0;
	int64_t retry_after = RETRY_AFTER_SECONDS;
	std::exception_ptr failure;
};

} // namespace duckdb
