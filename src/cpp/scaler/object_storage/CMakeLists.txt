# opentelemetry-cpp's SDK and OTLP/HTTP exporters, with protobuf, abseil, and curl, all static; the dependency lookups
# its package runs must find the static OpenSSL and zlib too, or the module would need their shared libraries at run time
set(OPENSSL_USE_STATIC_LIBS ON)
set(ZLIB_USE_STATIC_LIBS ON)
find_package(opentelemetry-cpp CONFIG REQUIRED COMPONENTS api sdk exporters_otlp_http)

# object_storage_server_objs ===========================================================================================

add_library(object_storage_server_objs OBJECT
    message.cpp
    object_storage_server.cpp
    object_manager.cpp
    telemetry.cpp
    telemetry_relay.cpp
)

target_link_libraries(object_storage_server_objs
    PUBLIC
        protocol_objs
        ymq_objs
        opentelemetry-cpp::logs
        opentelemetry-cpp::metrics
        opentelemetry-cpp::otlp_http_exporter
        opentelemetry-cpp::otlp_http_log_record_exporter
        opentelemetry-cpp::otlp_http_metric_exporter
        opentelemetry-cpp::otlp_recordable
        opentelemetry-cpp::resources
        opentelemetry-cpp::trace
)

# object_storage_server python =========================================================================================
scaler_add_python_module(
    TARGET py_object_storage_server
    MODULE_NAME object_storage_server
    INSTALL_DEST scaler/object_storage
    SOURCES pymod_object_storage_server.cpp
    LINK_LIBRARIES
        protocol_objs
        ymq_objs
        object_storage_server_objs
        CapnProto::capnp
        CapnProto::kj
)
