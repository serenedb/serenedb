#pragma once

#include <absl/strings/str_cat.h>
#include <curl/curl.h>
#include <utility>

#include "iresearch/httpfs/http/httpfs_client.hpp"

namespace duckdb {
class HTTPLogger;
class FileOpener;
struct FileOpenerInfo;
class HTTPState;
class HTTPFSCurlClient;

std::string SelectCURLCertPath();

class CURLURLHandle {
private:
	explicit CURLURLHandle(CURLU *handle_p);
	friend class HTTPFSCurlClient;

public:
	CURLURLHandle(const CURLURLHandle &other);
	~CURLURLHandle();

	CURLURLHandle &operator=(const CURLURLHandle &) = delete;

public:
	CURLU *Get() {
		return handle;
	}

private:
	CURLU *handle;
};

class CURLHandle {
private:
	CURLHandle();

public:
	explicit CURLHandle(bool use_native_ca);
	~CURLHandle();

public:
	operator CURL *() { // NOLINT(google-explicit-constructor)
		return curl;
	}
	CURLcode Execute() {
		return curl_easy_perform(curl);
	}
	template <class T>
	void SetOption(CURLoption option, T value) {
		auto result = curl_easy_setopt(curl, option, value);
		if (result != CURLE_OK) {
			throw IOException("Failed to set curl option %d: %s", static_cast<int>(option), curl_easy_strerror(result));
		}
	}
	uint16_t GetResponseCode();

private:
	CURL *curl = nullptr;
};

class CURLRequestHeaders {
	friend class HTTPFSCurlClient;

public:
	CURLRequestHeaders() = default;
	CURLRequestHeaders(CURLRequestHeaders &&other) noexcept : headers(other.headers) {
		other.headers = nullptr;
	}
	CURLRequestHeaders &operator=(CURLRequestHeaders &&other) noexcept {
		std::swap(headers, other.headers);
		return *this;
	}
	CURLRequestHeaders(const CURLRequestHeaders &) = delete;
	CURLRequestHeaders &operator=(const CURLRequestHeaders &) = delete;
	~CURLRequestHeaders() {
		if (headers) {
			curl_slist_free_all(headers);
		}
		headers = nullptr;
	}

private:
	curl_slist *Get() const {
		return headers;
	}

public:
	void Add(const char *header) {
		auto new_headers = curl_slist_append(headers, header);
		if (!new_headers) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_OUT_OF_MEMORY), ERR_MSG("Failed to allocate curl request headers"),
			                ERR_HINT(OUT_OF_MEMORY_HINT));
		}
		headers = new_headers;
	}
	void Add(std::string_view name, std::string_view value) {
		if (HTTPFSHeaderValue::IsEmpty(value)) {
			Add(absl::StrCat(name, ";").c_str());
		} else {
			Add(absl::StrCat(name, ": ", value).c_str());
		}
	}

private:
	curl_slist *headers = nullptr;
};

} // namespace duckdb
