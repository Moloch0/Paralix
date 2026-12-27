#pragma once
#include "../execution.hpp"
#include <array>
#include <deque>
#include <vector>
#ifdef _WIN32
#include <winsock2.h>
#else
#include <poll.h>
#include <sys/socket.h>
#endif

namespace paralix::python::detail_io {
#ifdef _WIN32
using Socket = SOCKET;
using Descriptor = WSAPOLLFD;
#else
using Socket = int;
using Descriptor = pollfd;
#endif

// The header mirrors _worker._header. Only the exception itself needs pickle.
// Zero length acknowledges END. A partial frame never blocks another socket.
struct Frame {
    std::array<std::uint64_t, 6> header{};
    std::optional<std::uint64_t> duration() const {
        if (header[2] == UINT64_MAX) return {};
        return header[2];
    }
    bool failed() const { return header[3] != 0; }
    bool fatal() const { return header[3] == 2; }
    Failure failure() const {
        return {data.substr(0, header[4]), data.substr(header[4], header[5]), fatal()};
    }
    std::string data;
    std::size_t offset = 0;
    bool read(Socket fd) {
        const bool body = offset >= sizeof(header);
        auto* dest = body ? data.data() : reinterpret_cast<char*>(header.data());
        const auto pos = body ? offset - sizeof(header) : offset;
        const auto size = body ? data.size() : sizeof(header);
        const auto n = ::recv(fd, dest + pos, int(std::min<std::size_t>(size - pos, 65536)), 0);
#ifndef _WIN32
        if (n < 0 && errno == EINTR) return false;
#endif
        if (n <= 0) throw std::runtime_error("Worker connection lost during reply");
        offset += n;
        if (pos + n != size) return false;
        if (body) return true;
        if (!header[0]) {
            if (header != decltype(header){}) throw std::runtime_error("Invalid END acknowledgement");
            return true;
        }
        if (header[3] > 2 || header[4] > header[0] || header[5] > header[0] - header[4] ||
            (failed() ? !header[4] : (header[4] || header[5])))
            throw std::runtime_error("Invalid Worker outcome");
        if (header[0] > data.max_size()) throw std::length_error("Oversized Worker reply");
        data.resize(header[0]);
        return false;
    }
};

// Only this reader touches the sockets. It never enters Python, even when
// another result is inside a decoder or a host callback holding the GIL.
inline void receive(Execution& run, const std::vector<Socket>& sockets,
                    std::vector<std::atomic<std::size_t>>& expected,
                    const std::atomic<bool>& ending, auto opened, auto handoff, auto terminal) {
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<std::pair<std::size_t, Frame>> ready;
    bool done = false;
    std::exception_ptr error;
    std::jthread reader([&](std::stop_token token) {
        std::optional<std::size_t> index;
        try {
            std::vector<Descriptor> fds;
            std::vector<std::size_t> slots;
            std::vector<Frame> frames(sockets.size());
            for (auto fd : sockets) {
                slots.push_back(fds.size());
                fds.push_back({fd, POLLIN, 0});
            }
            using Clock = std::chrono::steady_clock;
            std::optional<Clock::time_point> stopping;
            while (!fds.empty() && !token.stop_requested()) {
                // Do not time out a legitimate business call during normal
                // drain. Bound only cancellation and missing END acknowledgments.
                if (run.stopped || (ending && std::ranges::all_of(expected,
                        [](const auto& i){ return i.load() == SIZE_MAX; }))) {
                    if (!stopping) stopping = Clock::now();
                    if (Clock::now() - *stopping >= std::chrono::seconds(2))
                        throw std::runtime_error("Worker did not acknowledge shutdown");
                }
#ifdef _WIN32
                int n = WSAPoll(fds.data(), static_cast<ULONG>(fds.size()), 100);
#else
                int n = ::poll(fds.data(), fds.size(), 100);
                if (n < 0 && errno == EINTR) continue;
#endif
                if (n < 0) throw std::runtime_error("Worker socket poll failed");
                for (auto k = fds.size(); n && k--;) {
                    if (!fds[k].revents) continue;
                    --n;
                    const auto slot = slots[k];
                    auto& frame = frames[slot];
                    const auto i = expected[slot].load();
                    if (i != SIZE_MAX) index = i;
                    if (frame.read(fds[k].fd)) {
                        if (!frame.header[0]) {
                            if (!ending || (index && !run.stopped))
                                throw std::runtime_error("Unexpected Worker exit");
                            fds[k] = fds.back(); fds.pop_back();
                            slots[k] = slots.back(); slots.pop_back();
                        } else {
                            if (!index || frame.header[1] != i) throw std::runtime_error("Unexpected Worker reply");
                            if (!run.stopped && frame.failed() && run.terminal_failure(frame.fatal())) terminal(i, frame);
                            else run.completed(i);
                            expected[slot] = SIZE_MAX;
                            if (!run.stopped) {
                                { std::lock_guard lock(mutex); ready.emplace_back(slot, std::move(frame)); }
                                changed.notify_one();
                            }
                            frame = {};
                        }
                    }
                    index.reset();
                }
            }
        } catch (...) {
            error = std::current_exception();
            run.stop({error, index});
            // Also wake a coordinator blocked sending an input.
            for (auto fd : sockets) ::shutdown(fd, 2);
        }
        { std::lock_guard lock(mutex); done = true; }
        changed.notify_one();
    });
    opened();
    for (;;) {
        std::unique_lock lock(mutex);
        changed.wait(lock, [&]{ return done || !ready.empty(); });
        if (ready.empty()) break;
        auto [slot, frame] = std::move(ready.front());
        ready.pop_front();
        lock.unlock();
        if (!run.stopped) handoff(slot, frame);
    }
    if (error) std::rethrow_exception(error);
}
} // namespace paralix::python::detail_io
