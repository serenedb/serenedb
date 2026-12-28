////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/system/printer.hpp"
#include "server/formats/arrow/aux_data.hpp"
#include "server/formats/arrow/scan.hpp"

namespace duckdb {

ArrowArrayScanState::ArrowArrayScanState(ClientContext& context)
  : context(context) {
  arrow_dictionary = nullptr;
}

ArrowArrayScanState& ArrowArrayScanState::GetChild(idx_t child_idx) {
  auto it = children.find(child_idx);
  if (it == children.end()) {
    auto child_p = std::make_unique<ArrowArrayScanState>(context);
    auto& child = *child_p;
    child.owned_data = owned_data;
    child.utf8_validation = utf8_validation;
    children.emplace(child_idx, std::move(child_p));
    return child;
  }
  if (!it->second->owned_data) {
    // Propagate down the ownership, for dictionaries in children
    D_ASSERT(owned_data);
    it->second->owned_data = owned_data;
  }
  return *it->second;
}

void ArrowArrayScanState::AddDictionary(std::unique_ptr<Vector> dictionary_p,
                                        ArrowArray* arrow_dict) {
  dictionary = std::move(dictionary_p);
  D_ASSERT(owned_data);
  D_ASSERT(arrow_dict);
  arrow_dictionary = arrow_dict;
  // Make sure the data referenced by the dictionary stays alive
  dictionary->BufferMutable().AddAuxiliaryData(
    std::make_unique<ArrowAuxiliaryData>(owned_data));
}

bool ArrowArrayScanState::HasDictionary() const {
  return dictionary != nullptr;
}

bool ArrowArrayScanState::CacheOutdated(ArrowArray* dictionary) const {
  if (!dictionary) {
    // Not cached
    return true;
  }
  if (dictionary == arrow_dictionary.get()) {
    // Already cached, not outdated
    return false;
  }
  return !arrow_dictionary ||
         dictionary->buffers != arrow_dictionary->buffers ||
         dictionary->length != arrow_dictionary->length ||
         dictionary->offset != arrow_dictionary->offset;
}

Vector& ArrowArrayScanState::GetDictionary() {
  D_ASSERT(HasDictionary());
  return *dictionary;
}

}  // namespace duckdb
