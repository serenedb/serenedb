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

#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

#include "iresearch/analysis/dict/string_table.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/hash/crypto.hpp"
#include "iresearch/utils/serializer/serde.hpp"

namespace irs::analysis {

struct StopwordSet final : duckdb::ObjectCacheEntry,
                           dict::StringSet<std::string> {
  static std::shared_ptr<const StopwordSet> GetOrBuild(
    duckdb::SharedObjectCache& cache, std::unique_ptr<StopwordSet> set) {
    set->digest = set->Hash();
    const auto name = ToHex(set->digest);
    return cache.GetOrBuild<StopwordSet>(std::string_view{name},
                                         [&] { return std::move(set); });
  }

  duckdb::idx_t GetEstimatedCacheMemory() const final { return MemoryBytes(); }

  Digest<Sha256::kDigestSize> digest;
};

struct StopwordsByDigest {};

template<typename Context>
void SerdeWrite(Context ctx, const std::shared_ptr<const StopwordSet>& set) {
  auto& out = ctx.io();
  if constexpr (std::is_same_v<typename Context::Arg, StopwordsByDigest>) {
    utils::detail::WriteString(out, AsChars(set->digest));
  } else {
    out.OnListBegin(set->Size());
    set->ForEach(
      [&](std::string_view word) { utils::detail::WriteString(out, word); });
    out.OnListEnd();
  }
}

template<typename Context>
void SerdeRead(Context ctx, std::shared_ptr<const StopwordSet>& set) {
  auto& in = ctx.io();
  auto words = std::make_unique<StopwordSet>();
  for (auto left = in.OnListBegin(); left != 0; --left) {
    words->Insert(in.ReadString());
  }
  in.OnListEnd();
  set =
    StopwordSet::GetOrBuild(Runtime::Get().SharedObjects(), std::move(words));
}

}  // namespace irs::analysis
