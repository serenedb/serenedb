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

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/core_functions/aggregate/sketch_blob.hpp"
#include "iresearch/utils/set_sketch.hpp"

namespace duckdb {

struct ApproxSetBlob {
	static constexpr uint8_t FORMAT = 16;

	static void Read(const string_t &blob, irs::SetSketch &set) {
		SketchReader reader(blob, FORMAT);
		set.Read(reader);
	}

	static double ReadCount(const string_t &blob) {
		SketchReader reader(blob, FORMAT);
		return irs::SetSketch::ReadCount(reader);
	}

	static SketchWriter Write(const irs::SetSketch &set) {
		SketchWriter writer(FORMAT);
		set.Write(writer);
		return writer;
	}
};

} // namespace duckdb
