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
#include <memory>
#include <optional>
#include <vector>

#include "iresearch/analysis/token_sink.hpp"
#include "iresearch/index/inverter/columnar_flush.hpp"
#include "iresearch/index/inverter/fields_inverter.hpp"
#include "iresearch/search/filters/filter.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/index_scan/offsets_collector.hpp"

namespace sdb::connector::highlight {

class LightweightMemoryIndex final : private irs::TokenConsumer {
 public:
  static LightweightMemoryIndex Create(
    std::shared_ptr<const irs::Filter> filter, irs::field_id id);

  irs::TokenSink& Begin(const irs::TokenTraits& traits);
  void Write(uint32_t count, size_t limit, duckdb::Vector& result);

 private:
  LightweightMemoryIndex(std::shared_ptr<const irs::Filter> filter,
                         irs::field_id id, irs::TermPredicate::ptr predicate,
                         std::optional<irs::bytes_view> lower);

  void Consume(irs::TokenBatch& batch, irs::DocRuns runs) final;
  void MatchTerms();
  void Prepare(uint32_t count);

  struct Cursor {
    uint32_t at;
    uint32_t end;
    uint32_t next;
  };

  std::shared_ptr<const irs::Filter> _filter;
  irs::TermPredicate::ptr _predicate;
  std::optional<irs::bytes_view> _lower;
  irs::FieldsInverter _fields;
  irs::FieldInverter* _field = nullptr;
  irs::TokenSink _sink;
  irs::ScatterScratch _scratch;
  irs::ScatteredField _rows;
  std::vector<Cursor> _terms;
  std::vector<uint32_t> _heads;
  FieldState _positional;
  std::vector<HitRange> _hits;
  irs::field_id _id;
};

}  // namespace sdb::connector::highlight
