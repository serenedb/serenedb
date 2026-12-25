////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <cmath>
#include <concepts>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>

#include "iresearch/common/exception.hpp"
#include "iresearch/common/serializer/encoding_util.hpp"
#include "iresearch/common/types/string_type.hpp"
#include "iresearch/formats/byte_cursor.hpp"

namespace duckdb {

struct SketchErrors {
	[[noreturn]] [[gnu::noinline]] static void Throw(const char *what) {
		throw InvalidInputException("Invalid sketch: %s", what);
	}
};

class SketchWriter {
public:
	explicit SketchWriter(uint8_t format) : bytes(1, static_cast<char>(format)) {
	}

	std::string_view Bytes() const {
		return bytes;
	}

	void Varint(uint64_t value) {
		uint8_t encoded[EncodingUtil::MaxLEB128Size<uint64_t>()];
		const auto size = EncodingUtil::EncodeUnsignedLEB128(encoded, value);
		bytes.append(const_char_ptr_cast(encoded), size);
	}

	template <class T>
	void Values(std::span<const T> values) {
		bytes.append(reinterpret_cast<const char *>(values.data()), values.size_bytes());
	}

	template <class T>
	void Values(std::span<T> values) {
		Values(std::span<const T> {values});
	}

private:
	std::string bytes;
};

class SketchReader {
public:
	SketchReader(const string_t &blob, uint8_t format)
	    : cursor(const_data_ptr_cast(blob.GetData()), blob.GetSize()) {
		if (cursor.ReadByte() != format) {
			Fail("unknown format");
		}
	}

	[[noreturn]] static void Fail(const char *what) {
		SketchErrors::Throw(what);
	}

	uint64_t Varint() {
		return cursor.ReadVarint();
	}

	template <class T>
	void Values(std::span<T> values) {
		const auto bytes = cursor.ReadBytes(values.size_bytes());
		if (values.empty()) {
			return;
		}
		memcpy(values.data(), bytes.data(), bytes.size());
		if constexpr (std::floating_point<T>) {
			for (const auto value : values) {
				if (!std::isfinite(value)) {
					Fail("a value is not finite");
				}
			}
		}
	}

	idx_t Remaining() const {
		return cursor.Remaining();
	}

	void Finish() const {
		if (!cursor.AtEnd()) {
			Fail("unexpected bytes at the end");
		}
	}

private:
	ByteCursor<SketchErrors> cursor;
};

} // namespace duckdb
