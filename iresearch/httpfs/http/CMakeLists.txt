target_sources(
  httpfs_extension
  PRIVATE httpfs.cpp httpfs_curl_client.cpp httpfs_transport.cpp
          http_request.cpp http_settings.cpp http_request_session.cpp
          http_state.cpp)
