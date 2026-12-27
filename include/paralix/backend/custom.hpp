#pragma once
#include <cstddef>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include "state.hpp"

namespace paralix::backend {
// Enter consume once per member. Report startup/loss before joining so
// blocked members can leave. No borrowed callback may outlive run().
struct Custom {
    std::size_t parallelism;
    std::function<void(const std::function<void()>& consume,
                       const std::function<void(std::exception_ptr)>& fail)> run;
    std::shared_ptr<detail::BackendState> state = std::make_shared<detail::BackendState>();
    std::optional<std::size_t> pull_batch_size, pull_threshold;
    bool hold_gil = false;
};
} // namespace paralix::backend
