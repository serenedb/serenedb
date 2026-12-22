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

#include <iresearch/common/types/vector.hpp>
#include <iresearch/common/types/vector_buffer.hpp>
#include <memory>
#include <utility>

namespace irs {

struct ImmutablePayloads final : duckdb::AuxiliaryDataHolder {
  explicit ImmutablePayloads(
    std::shared_ptr<const void> owner = nullptr) noexcept
    : owner{std::move(owner)} {}

  bool CertifiesImmutablePayloads() const final { return true; }

  std::shared_ptr<const void> owner;
};

void CertifyPayloads(duckdb::Vector& vector,
                     const std::shared_ptr<const void>& owner = nullptr);

}  // namespace irs
