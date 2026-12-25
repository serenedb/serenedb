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

inline constexpr IndexFeatures kPos = IndexFeatures::Freq | IndexFeatures::Pos;

template<typename FieldTraits, typename Factory>
auto PostingsReader::IteratorImpl(IndexFeatures enabled, Factory&& factory) {
  switch (ToIndex(enabled)) {
    case kPosOffs: {
      using Traits = IteratorTraitsImpl<true, true, true>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    case kPos: {
      using Traits = IteratorTraitsImpl<true, true, false>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    case IndexFeatures::Freq: {
      using Traits = IteratorTraitsImpl<true, false, false>;
      if constexpr ((FieldTraits::Features() & Traits::Features()) ==
                    Traits::Features()) {
        return std::forward<Factory>(factory)
          .template operator()<Traits, FieldTraits>();
      }
    } break;
    default:
      break;
  }
  using Traits = IteratorTraitsImpl<false, false, false>;
  return std::forward<Factory>(factory)
    .template operator()<Traits, FieldTraits>();
}

template<typename Factory>
auto PostingsReader::IteratorImpl(IndexFeatures field_features,
                   IndexFeatures required_features, Factory&& factory) {
  // get enabled features as the intersection
  // between requested and available features
  const auto enabled = field_features & required_features;

  switch (ToIndex(field_features)) {
    case kPosOffs: {
      using FieldTraits = IteratorTraitsImpl<true, true, true>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    case kPos: {
      using FieldTraits = IteratorTraitsImpl<true, true, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    case IndexFeatures::Freq: {
      using FieldTraits = IteratorTraitsImpl<true, false, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
    default: {
      using FieldTraits = IteratorTraitsImpl<false, false, false>;
      return IteratorImpl<FieldTraits>(enabled, std::forward<Factory>(factory));
    }
  }
}

inline PostingsCursor::ptr PostingsReader::Open(
  PostingsHandles handles, IndexFeatures field_features,
                                         IndexFeatures required_features) {
                                         return IteratorImpl(
    field_features, required_features,
    [&]<typename IteratorTraits, typename FieldTraits> -> PostingsCursor::ptr {
      return Resolve(
        handles.doc, [&]<typename InputType> -> PostingsCursor::ptr {
          return std::make_unique<
            PostingsStream<IteratorTraits, FieldTraits, InputType>>(
            handles.doc, handles.pos, handles.pay);
        });
    });
}

inline void PostingsReader::ForEachDoc(PostingsHandles handles,
                                IndexFeatures field_features,
                                const PostingMeta& meta,
                                TermReader::Acceptor acceptor) {
IteratorImpl(
    field_features, IndexFeatures::None,
    [&]<typename IteratorTraits, typename FieldTraits> {
      Resolve(handles.doc, [&]<typename InputType> {
        PostingsStream<IteratorTraits, FieldTraits, InputType> stream{
          handles.doc, handles.pos, handles.pay};
        stream.Reset(meta, {});
        doc_id_t docs[doc_limits::kBlockSize];
        while (const auto n = stream.NextDocs(docs, nullptr)) {
          for (uint32_t i = 0; i != n; ++i) {
            SDB_ASSERT(doc_limits::valid(docs[i]));
            if (!acceptor(docs[i])) {
              return;
            }
          }
        }
      });
    });
}

