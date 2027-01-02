target_sources(iresearch PRIVATE tokenizers/text.cpp tokenizer.cpp)

if(IRESEARCH_BENCH)
    return()
endif()

target_sources(
    iresearch
    PRIVATE
        delim/pattern.cpp
        dict/snowball_stemmer.cpp
        dict/stem_cache.cpp
        dict/stopwords_loader.cpp
        fast_text/model.cpp
        token_attributes.cpp
        tokenizers/classification.cpp
        tokenizers/collation.cpp
        tokenizers/delimited.cpp
        tokenizers/html_strip.cpp
        tokenizers/icu_text.cpp
        tokenizers/keyword.cpp
        tokenizers/multi_delimited.cpp
        tokenizers/nearest_neighbors.cpp
        tokenizers/ngram.cpp
        tokenizers/normalizing.cpp
        tokenizers/path_hierarchy.cpp
        tokenizers/pattern.cpp
        tokenizers/pipeline.cpp
        tokenizers/shingle.cpp
        tokenizers/solr_synonyms.cpp
        tokenizers/sparse_ngram.cpp
        tokenizers/split_by_non_alpha.cpp
        tokenizers/stemming.cpp
        tokenizers/stopwords.cpp
        tokenizers/union.cpp
        tokenizers/wildcard.cpp
        tokenizers/wordnet_synonyms.cpp
)
