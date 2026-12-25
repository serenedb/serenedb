//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/platform.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/utils/shared.hpp"

#include <absl/strings/str_cat.h>

#include <string>
#include <string_view>

#if defined(_WIN32) || defined(__APPLE__) || defined(__FreeBSD__)
#else
#if !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#include <features.h>
#ifndef __USE_GNU
#define __MUSL__
#endif
#undef _GNU_SOURCE /* don't contaminate other includes unnecessarily */
#else
#include <features.h>
#ifndef __USE_GNU
#define __MUSL__
#endif
#endif
#endif

namespace duckdb {

std::string DuckDBPlatform() { // NOLINT: allow definition in header
#ifdef DUCKDB_CUSTOM_PLATFORM
	return IRS_TO_STRING(DUCKDB_CUSTOM_PLATFORM);
#else
	std::string_view os = "linux";
#if INTPTR_MAX == INT64_MAX
	std::string_view arch = "amd64";
#elif INTPTR_MAX == INT32_MAX
	std::string_view arch = "i686";
#else
#error Unknown pointer size or missing size macros!
#endif
	std::string_view postfix;

#ifdef _WIN32
	os = "windows";
#elif defined(__APPLE__)
	os = "osx";
#elif defined(__FreeBSD__)
	os = "freebsd";
#endif
#if defined(__aarch64__) || defined(__ARM_ARCH_ISA_A64)
	arch = "arm64";
#endif

#if defined(__MUSL__)
	if (os == "linux") {
		postfix = "_musl";
	}
#endif

#if defined(__ANDROID__)
	postfix = "_android";
#endif
#ifdef __MINGW32__
	postfix = "_mingw";
#endif
	return absl::StrCat(os, "_", arch, postfix);
#endif
}

} // namespace duckdb
