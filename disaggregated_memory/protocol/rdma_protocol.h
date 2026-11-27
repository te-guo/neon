#pragma once
#include "disaggregated_memory_page.h"
#include <array>

namespace disaggregated_memory {

constexpr size_t RAT_SYNC_BATCH = 256;
constexpr size_t ACCESS_PAGE_BATCH = 128;
constexpr size_t RECEIVE_DEPTH = 32;
enum RDMACommand { sync_rat_, async_flush_page_, sync_flush_page_, access_page_, report_gc_, register_page_, unregister_page_ };

struct TenantTimelineId {
    std::array<uint8_t, 16> tenant, timeline;

    bool operator<(const TenantTimelineId& other) const {
        return tenant < other.tenant || (tenant == other.tenant && timeline < other.timeline);
    }
    bool operator!=(const TenantTimelineId& other) const {
        return tenant != other.tenant || timeline != other.timeline;
    }
};

struct GCReport {
    TenantTimelineId id;
    uint64_t horizon;
};

struct RDMARequest {
    RDMACommand command;
    union {
        NeonDisaggregatedPageSlot async_flush_page;
        NeonDisaggregatedPageSlot sync_flush_page;
        GCReport report_gc;
        DMPageKey register_page;
        DMPageKey unregister_page;
        uint64_t sync_rat;
        struct {
            uint32_t count;
            DMPageKey keys[ACCESS_PAGE_BATCH];
        } access_page;
    };
};

struct RDMAReply {
    RDMACommand command;
    union {
        struct {
            uint32_t count;
            DMPageKey keys[RAT_SYNC_BATCH];
        } sync_rat;
        uint64_t report_gc;
        struct {
            bool registered;
            bool exists;
            uint64_t offset;
        } register_page;
    };
};

union RDMABuffer {
    RDMARequest request;
    RDMAReply reply;
    NeonDisaggregatedPageSlot slot;
};

// Exchanged on the TCP connection before RC QPs enter RTR/RTS.
struct QPConfig {
    uint32_t qp_num;
    uint16_t lid;
    uint8_t gid[16];
    uint32_t mtu;
    uint64_t address;
    uint64_t slots;
    uint32_t rkey;
};

} // namespace disaggregated_memory
