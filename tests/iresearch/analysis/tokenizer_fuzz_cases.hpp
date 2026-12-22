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

#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "tests/iresearch/analysis/tokenizer_fuzz_specs.hpp"

namespace tests::fuzz {

using Specs = std::span<const Spec* const>;

void CheckTraits(Specs specs);
void CheckEdgeCases(Specs specs);
void CheckMutations(Specs specs);
void CheckBlockFill(Specs specs);
void CheckStableTerms(Specs specs);
void CheckRecovery(Specs specs);
void CheckBatchBoundaries(Specs specs);
void CheckHugeValues(Specs families);
void CheckRebinds(Specs specs);
void CheckMemoryUsage(Specs specs);

struct LoadPart {
  const Spec* spec;
  uint32_t part;
};

std::vector<LoadPart> LoadParts(Specs families);
std::string LoadPartName(const LoadPart& load);
void CheckLoad(const LoadPart& load);

}  // namespace tests::fuzz
