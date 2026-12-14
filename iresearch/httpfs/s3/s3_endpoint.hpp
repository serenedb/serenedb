#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/optional_idx.hpp"

namespace duckdb {

class S3AuthParams;
struct S3AuthResolver;

class NormalizedS3Endpoint {
	friend class S3AuthParams;
	friend struct S3AuthResolver;

public:
	NormalizedS3Endpoint() = default;

public:
	//! Construction and comparison
	static NormalizedS3Endpoint Parse(const std::string &endpoint, bool fallback_use_ssl);
	bool operator==(const NormalizedS3Endpoint &other) const;

	//! Endpoint properties
	bool IsEmpty() const;
	bool IsIPv6() const;
	bool UsesSSL() const;
	const std::string &GetHost() const;
	const std::string &GetBasePath() const;
	std::string GetAuthority() const;
	std::string_view GetProtocol() const;
	std::string GetCanonicalValue() const;

private:
	enum class Scheme : uint8_t { HTTP, HTTPS };

private:
	//! Provider finalization helpers
	bool IsDefaultPort() const;
	void SetHost(std::string host_p);

private:
	//! Endpoint authority and scheme
	std::string host;
	optional_idx port;
	Scheme scheme = Scheme::HTTPS;
	bool is_ipv6 = false;

	//! Request path prefix
	std::string base_path;
};

} // namespace duckdb
