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

#include <cstddef>
#include <cstdint>

namespace irs::ordering::tuning {

template<typename T>
inline constexpr size_t kComparedItems = sizeof(T) <= 16 ? 20 : 16;
inline constexpr uint32_t kDigitBits = 11;
inline constexpr size_t kTieCost = 10;
inline constexpr size_t kTwoPassItems =
  (size_t{1} << (2 * kDigitBits)) / kTieCost;
inline constexpr int kTextBitsPerRowBit = 3;
inline constexpr size_t kBucketBytes = size_t{1} << 16;
inline constexpr uint32_t kSplitBits = 9;
inline constexpr size_t kCrowdedBytes = size_t{1} << 16;
inline constexpr size_t kCrowdedWays = 12;

inline constexpr size_t kUneven = 32;
inline constexpr size_t kMergedInParts = 512;
inline constexpr size_t kMergedInputs = 8;
inline constexpr size_t kMergedWideInputs = 32;

struct OrderLimits {
  size_t rows_per_break;
  size_t rows_per_break_nearby;
  size_t mixed_pieces;
};

inline constexpr OrderLimits kPositionOrder{64, 16, 2};
inline constexpr OrderLimits kRadixOrder{64, 16, 16};
inline constexpr OrderLimits kRadixWideOrder{64, 16, 32};
inline constexpr OrderLimits kComparedOrder{8, 4, ~size_t{0}};
inline constexpr size_t kOrderLooked = 128;
inline constexpr size_t kOrderRowsPerBreak = 512;
inline constexpr size_t kOrderBreaks = 8;
inline constexpr size_t kOrderSkipped = 8;
inline constexpr size_t kOrderFirm = 4;
inline constexpr size_t kOrderChecked = 16;
inline constexpr size_t kOrderSlack = 256;
inline constexpr size_t kOrderWatched = 32;
inline constexpr size_t kOrderStretch = 32;
inline constexpr size_t kOrderDropped = 16;
inline constexpr size_t kOrderTied = 256;

inline constexpr size_t kWindowRows = size_t{1} << 9;
inline constexpr size_t kWindowLeast = size_t{1} << 6;
inline constexpr size_t kWindowTotal = size_t{1} << 11;
inline constexpr size_t kWindowCached = size_t{1} << 14;
inline constexpr size_t kWindowFewest = 8;
inline constexpr size_t kWindowFewestShared = 192;
inline constexpr size_t kWindowStretch = 16;
inline constexpr size_t kOpenInputCost = 8;
inline constexpr size_t kStretchCost = 8;
inline constexpr double kMostWindowCost = 4;
inline constexpr size_t kStretchesWatched = size_t{1} << 8;
inline constexpr size_t kRoomyInputs = 128;
inline constexpr size_t kOpenedSingly = 4;
inline constexpr size_t kMostlyIdle = 4;

inline constexpr size_t kMergeSamples = 32;
inline constexpr size_t kExactSamples = 128;
inline constexpr size_t kPartRows = size_t{1} << 17;
inline constexpr size_t kLeastPartRows = size_t{1} << 14;
inline constexpr size_t kPieceRowsPerPart = 256;

inline constexpr size_t kMovedRow = 96;
inline constexpr size_t kMostPieces = size_t{1} << 10;
inline constexpr size_t kJoinedPieces = 16;
inline constexpr size_t kUnitRows = size_t{1} << 15;
inline constexpr size_t kUnit = size_t{1} << 23;
inline constexpr size_t kLeastUnit = size_t{1} << 16;
inline constexpr size_t kPage = size_t{1} << 18;
inline constexpr size_t kLeastPage = size_t{1} << 14;
inline constexpr size_t kPagesPerRun = 3;
inline constexpr size_t kPagesHeld = 32;
inline constexpr size_t kMostRuns = 96;

inline constexpr size_t kMaskedPartition = 256;
inline constexpr size_t kSampledSelect = 600;
inline constexpr size_t kSampledCentral = 5000;

inline constexpr size_t kPositionsTied = size_t{1} << 17;

inline constexpr uint32_t kCountedBits = 16;
inline constexpr size_t kCountedPerRow = 4;
inline constexpr size_t kFrequentLooked = size_t{1} << 9;

inline constexpr size_t kReplayedShare = 3;
inline constexpr size_t kToldShare = 8;

}  // namespace irs::ordering::tuning
