#pragma once

// The object storage server's span, metric, and attribute names; the Python processes keep theirs in
// scaler/utility/semantic_conventions.py.

namespace scaler {
namespace object_storage {

static constexpr const char* tracerName = "scaler.object_storage";
static constexpr const char* meterName  = "scaler.object_storage";
static constexpr const char* loggerName = "scaler.object_storage";

// spans, one per traced request
static constexpr const char* setSpan       = "scaler.object_storage.set";
static constexpr const char* getSpan       = "scaler.object_storage.get";
static constexpr const char* deleteSpan    = "scaler.object_storage.delete";
static constexpr const char* duplicateSpan = "scaler.object_storage.duplicate";

// attributes
static constexpr const char* objectIDAttribute     = "scaler.object.id";
static constexpr const char* requestTypeAttribute  = "scaler.object_storage.request";
static constexpr const char* payloadBytesAttribute = "scaler.object_storage.payload_bytes";

// metrics
static constexpr const char* requestsMetric        = "scaler.object_storage.requests";
static constexpr const char* requestBytesMetric    = "scaler.object_storage.request.bytes";
static constexpr const char* requestDurationMetric = "scaler.object_storage.request.duration";
static constexpr const char* objectsMetric         = "scaler.object_storage.objects";
static constexpr const char* uniqueObjectsMetric   = "scaler.object_storage.unique_objects";
static constexpr const char* bytesMetric           = "scaler.object_storage.bytes";
static constexpr const char* pendingRequestsMetric = "scaler.object_storage.pending_requests";
static constexpr const char* pendingObjectsMetric  = "scaler.object_storage.pending_objects";
static constexpr const char* oldestPendingMetric   = "scaler.object_storage.oldest_pending";

};  // namespace object_storage
};  // namespace scaler
