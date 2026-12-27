#pragma once
#include <mutex>
#include <stdexcept>

namespace paralix::detail {
// Registration, the first nonempty run and close share a single ordering.
// A run holds a reservation, never the state mutex, while doing actual work.
class BackendState {
    bool frozen_ = false, busy_ = false, closed_ = false;
    void check_registration_locked() const {
        if (closed_ || frozen_) throw std::logic_error("Backend registration is closed");
    }
    void check_locked(bool inlined) const {
        if (closed_) throw std::logic_error("Backend is closed");
        if (!inlined && busy_) throw std::logic_error("Backend is already running");
    }
    mutable std::mutex mutex_;
public:
    void check_registration() const {
        std::lock_guard lock(mutex_);
        check_registration_locked();
    }
    // Allow registration during the host's bind hook, but no execution yet.
    void reserve_registration() {
        std::lock_guard lock(mutex_);
        check_registration_locked();
        check_locked(false);
        busy_ = true;
    }
    void freeze_registration() {
        std::lock_guard lock(mutex_);
        frozen_ = true;
    }
    void add(auto&& commit) {
        std::lock_guard lock(mutex_);
        // Callable construction runs outside the lock and may itself start a run.
        check_registration_locked();
        commit();
    }
    auto inspect_idle(auto&& read) const {
        std::lock_guard lock(mutex_);
        check_locked(false);
        return read();
    }
    void acquire(bool inlined, auto validate) {
        std::lock_guard lock(mutex_);
        check_locked(inlined);
        validate();
        if (!inlined) busy_ = true;
    }
    void acquire(bool inlined = false) { acquire(inlined, []{}); }
    void release(bool retire = false) noexcept {
        std::lock_guard lock(mutex_);
        busy_ = false;
        closed_ = closed_ || retire;
    }
    bool close() {
        std::lock_guard lock(mutex_);
        if (busy_) throw std::logic_error("Cannot close an active backend");
        if (closed_) return false;
        closed_ = true;
        return true;
    }
};
} // namespace paralix::detail
