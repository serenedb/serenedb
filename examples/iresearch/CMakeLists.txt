add_library(
    iresearch-examples
    OBJECT
    main.cpp
    basic.cpp
    geo.cpp
    segments.cpp
    text_filters.cpp
)
target_link_libraries(iresearch-examples PUBLIC iresearch sereneserver)
