#pragma once

#include <cstddef>

namespace scaler {
namespace object_storage {

static constexpr const size_t memoryLimitInBytes = 6uz << 40;  // 6 TB
static constexpr const char* defaultAddr         = "127.0.0.1";
static constexpr const char* defaultPort         = "55555";

// export requests a server holds for the scheduler to take, as the Python processes' relay buffer holds
static constexpr const size_t otelRelayBufferCapacity = 1024;

// request duration histogram bounds, in seconds: from a lookup to a get that waits minutes for its object
static constexpr const double requestDurationBoundsSeconds[] = {
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300};

};  // namespace object_storage
};  // namespace scaler
