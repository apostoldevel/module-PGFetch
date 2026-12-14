#pragma once

#ifdef WITH_POSTGRESQL

#include "apostol/fetch_client.hpp"
#include "apostol/http.hpp"
#include "apostol/logger.hpp"
#include "apostol/module.hpp"
#include "apostol/pg.hpp"

#include <chrono>
#include <deque>
#include <filesystem>
#include <functional>
#include <memory>
#include <nlohmann/json.hpp>
#include <optional>
#include <string>
#include <string_view>

// Path `single` of the notify channel `http` needs the db-platform subscriber;
// a libapostol without it builds the module with the path `legacy` only.
#if defined(WITH_DB_PLATFORM) && __has_include("apostol/notify_subscriber.hpp")
#include "apostol/notify_subscriber.hpp"
#define PGFETCH_NOTIFY 1
#endif

namespace apostol
{

class Application;
class EventLoop;

// ─── PGFetch ─────────────────────────────────────────────────────────────────
//
// Helper module that listens for PG NOTIFY on channel "http", fetches
// outbound HTTP requests via FetchClient, and stores responses back in PG.
//
// Two paths, by the mode of the notify channel `http` (notify.send decides
// which one a request takes; both may be live during a switch):
//
// Path `legacy` — a NOTIFY on "http" carries the request id, every listener
// hears it:
//   on_start()  → probe for http.take/http.sweep, pool_.listen("http", ...)
//   on_notify() → parse request_id, enqueue FetchTask (once per id)
//   on_ready    → LISTEN confirmed: re-probe, sweep due in sweep_age seconds
//   heartbeat() → process_queue() + check_timeouts() + sweep when due
//   on_stop()   → pool_.unlisten("http"); a request out on the wire is
//                 failed, outcome unknown — in a build with the path
//                 `single`, only once busy() has waited for it (the stop
//                 budget of process.stop_timeout): an answer in time is stored
//
// Path `single` — a row of notify.queue, handed to one PGFetch:
//   heartbeat() → until the channel is read `single`: notify.channel_policy;
//                 then a NotifySubscriber of `http` for the life of the module
//                 (rows are brought to their end in any mode)
//   a row       → the first delivery reads the request by http.take, a repeat
//                 by http.retake (a lifetime that elapsed meanwhile closes it
//                 as outcome unknown, with the fail callback)
//   an outcome  → its store, the callback and notify.ack in one transaction,
//                 written only into an open request (http.try_*): a sender
//                 whose row went to another is refused (NT409) and rolled back
//   on_stopping → nothing new taken; busy() while a request is on the wire
//   on_stop()   → a request still on the wire is NOT failed: its row returns
//                 by its lease and is sent again under the same headers (the
//                 idempotency key); one not sent is given back (nack)
//
// SQL functions used:
//   SELECT * FROM http.take('{id}'::uuid)       — the row to send; none = drop silently
//   SELECT * FROM http.sweep(age, limit)        — requests whose NOTIFY may be lost
//   SELECT * FROM http.request('{id}'::uuid)    — instead of take on a database without it
//   SELECT http.create_response(...)             — store response  } one transaction
//   SELECT "schema"."done"('{id}')               — done callback   }
//   SELECT http.fail('{id}'::uuid, '{message}')  — mark failed     } one transaction
//   SELECT "schema"."fail"('{id}', '{message}')  — fail callback   }
// Path `single` besides:
//   SELECT * FROM http.retake('{id}'::uuid)      — the row to send again; none = closed
//   SELECT http.try_create_response(...)         — response + done, open rows only } with
//   SELECT http.try_fail('{id}'::uuid, '{msg}')  — failed, open rows only          } notify.ack
//
// Mirrors v1 CPGFetch from src/modules/Helpers/PGFetch/.
//
class PGFetch final : public Module
{
public:
    PGFetch(Application& app, EventLoop& loop);

    std::string_view name() const override { return "PGFetch"; }
    bool enabled() const override { return enabled_; }

    // PGFetch does not handle incoming HTTP requests — it's a helper.
    bool execute(const HttpRequest&, HttpResponse&) override { return false; }

    void on_start() override;
    void on_stop() override;
    void heartbeat(std::chrono::system_clock::time_point now) override;
#ifdef PGFETCH_NOTIFY
    void on_stopping() override;
    bool busy() const override;
#endif

    // "schema.func" → "schema"."func"; anything else — nullopt. The form
    // http.create_request accepts; parts are quoted as they are, matching the
    // check in http.fetch (nspname/proname compared exactly), so a callback
    // name is never SQL.
    static std::optional<std::string> callback_ident(std::string_view name);

private:
    // How a request row is read: unknown until the probe answers.
    enum class Source { unknown, take, request };

    struct FetchTask
    {
        std::string id;                // request UUID
        nlohmann::json payload;        // parsed from http.take()/http.request()
        bool in_progress{false};
        bool sent{false};              // the HTTP request went out: its outcome is the remote's
        bool settling{false};          // do_done/do_fail under way: the deadline no longer applies
        bool timed_out{false};
        std::chrono::steady_clock::time_point deadline;
#ifdef PGFETCH_NOTIFY
        // Path `single`: the row of notify.queue the request came with; its
        // outcome goes out beside notify.ack under this token. A delivery of
        // the same row that came while the outcome was on its way replaces it.
        std::optional<db_platform::NotifyRow> row;
#endif
    };

    void on_notify(std::string_view channel, std::string_view payload);
    void on_listen_ready();
    void enqueue(std::string id);
    void probe();
    void do_sweep();
    void do_query(std::shared_ptr<FetchTask> task);
    void do_curl(std::shared_ptr<FetchTask> task);
    void fetch_attachment(std::shared_ptr<FetchTask> task);
    void send_request(std::shared_ptr<FetchTask> task, const std::string& method,
                      const std::string& url, const nlohmann::json& fields, std::string content);
    void do_done(std::shared_ptr<FetchTask> task, const FetchResponse& resp);
    void do_fail(std::shared_ptr<FetchTask> task, std::string_view message);

    std::string callback_of(const FetchTask& task, const char* key) const;

    void process_queue();
    void check_timeouts(std::chrono::steady_clock::time_point now);
    void remove_task(const std::string& id);
    void settle_threw(const std::shared_ptr<FetchTask>& task, std::string_view what);
    template <typename Send>
    void settle_guarded(const std::shared_ptr<FetchTask>& task, Send&& send);

#ifdef PGFETCH_NOTIFY
    // The statement written instead when the first one failed (a callback
    // that threw); empty — none. Given the error.
    using Fallback = std::function<std::string(std::string_view error)>;

    void read_mode();
    void start_notify();
    void on_row(const db_platform::NotifyRow& row);
    void done_single(std::shared_ptr<FetchTask> task, const FetchResponse& resp);
    void fail_single(std::shared_ptr<FetchTask> task, std::string_view message);
    void settle_single(std::shared_ptr<FetchTask> task, std::string sql, Fallback fallback);
    void settle_again(std::shared_ptr<FetchTask> task, db_platform::NotifyRow row, std::string sql,
                      Fallback fallback, bool last);
    void settle_stale(std::shared_ptr<FetchTask> task, const db_platform::NotifyRow& row,
                      std::string sql, Fallback fallback);
    void give_back(const std::shared_ptr<FetchTask>& task, std::string_view reason);
    void stop_notify();
#endif

    PgPool&      pool_;
    Logger&      log_;
    FetchClient  fetch_;
    std::filesystem::path files_path_;
    std::size_t max_attachment_size_ = 64 * 1024 * 1024;   // max_attachment_size; 0 — none
    long        timeout_ms_;
    long        sweep_age_s_;
    long        sweep_limit_;
    bool        sweep_possible_;   // on_ready exists and timeout bounds a flight
    bool        enabled_;

    Source      source_{Source::unknown};
    bool        probing_{false};
    std::chrono::steady_clock::time_point next_probe_{};

    // A sweep covers what was lost before ready_at_ once it runs sweep_age
    // after it; sweep_started_ tells whether the one in flight did.
    std::optional<std::chrono::steady_clock::time_point> sweep_due_;
    std::optional<std::chrono::steady_clock::time_point> ready_at_;
    std::chrono::steady_clock::time_point sweep_started_{};
    bool        sweeping_{false};
    // Latched by the framework when the shutdown begins — at quiesce() on
    // a libapostol that has it, at on_stop() on an older one: nothing more goes out.
    ModuleManager& modules_;

#ifdef PGFETCH_NOTIFY
    EventLoop&  loop_;
    std::string node_;
    // The probe found what path `single` needs (notify.take, http.retake,
    // http.try_create_response, http.try_fail); false — the path stays off.
    bool        single_possible_{false};
    bool        reading_mode_{false};
    long        refused_lease_{-1};   // the lease last refused (read_mode), said once
    std::chrono::steady_clock::time_point next_mode_{};
    std::unique_ptr<db_platform::NotifySubscriber> notify_;
#endif

    std::deque<std::shared_ptr<FetchTask>> queue_;

};

} // namespace apostol

#endif // WITH_POSTGRESQL
