#pragma once

#include "iresearch/original/std/memory.hpp"
#include "iresearch/original/std/locale.hpp"
#include "iresearch/original/std/sstream.hpp"
#include "iresearch/common/unique_ptr.hpp"
#include "iresearch/common/shared_ptr.hpp"

#ifndef DUCKDB_CLANG_TIDY
namespace std {
template <class C>
bool isspace(C c) {
	static_assert(sizeof(C) == 0, "Use StringUtil::CharacterIsSpace instead of isspace!");
	return false;
}
#ifndef DUCKDB_ENABLE_DEPRECATED_API
template <class T, class... ARGS>
static std::unique_ptr<T> make_unique(ARGS &&...__args) { // NOLINT: mimic std style
	static_assert(sizeof(T) == 0, "Use make_uniq instead of make_unique!");
	return nullptr;
}

template <class T, class... ARGS>
static std::shared_ptr<T> make_shared(ARGS &&...__args) { // NOLINT: mimic std style
	static_assert(sizeof(T) == 0, "Use make_shared_ptr instead of make_shared!");
	return nullptr;
}
#endif // DUCKDB_ENABLE_DEPRECATED_API

template <class charT, class traits = char_traits<charT>, class Allocator = allocator<charT>>
class basic_stringstream_mock;

typedef basic_stringstream_mock<char> stringstream;

} // namespace std

using std::isspace;
using std::make_shared;
using std::make_unique;
#endif
