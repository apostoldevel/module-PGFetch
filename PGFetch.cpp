#ifdef WITH_POSTGRESQL

#include "PGFetch.hpp"
#include "apostol/application.hpp"

#include "apostol/pg_utils.hpp"
#include "apostol/base64.hpp"
#include "apostol/file_utils.hpp"

#include <fmt/format.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstdio>
#include <stdexcept>
#include <fcntl.h>
#include <linux/openat2.h>
#include <strings.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace apostol
{

namespace
{

// The shortest resend age over the fetch timeout: the flight itself is bounded
// by timeout + 10 s (the task deadline), and the age of a row counts from its
// INSERT, not its COMMIT — 20 s more for the producer's transaction.
constexpr long sweep_age_margin_s = 10 + 20;

constexpr auto probe_retry  = std::chrono::seconds(5);
constexpr auto sweep_retry  = std::chrono::seconds(10);
#ifdef PGFETCH_NOTIFY
constexpr auto mode_every   = std::chrono::seconds(10);
#endif

// "…" with every " doubled. Local on purpose: pq_quote_ident arrived in
// libapostol only with a569f64, and this module builds against older
// pins in other projects.
std::string quote_ident(std::string_view name)
{
    std::string out;
    out.reserve(name.size() + 2);
    out += '"';
    for (char c : name) {
        if (c == '"')
            out += '"';
        out += c;
    }
    out += '"';
    return out;
}

// Any bytes as a bytea expression: a NUL or invalid UTF-8 in a response body
// would break a text literal and, with it, storing the response.
std::string bytea_sql(std::string_view bytes)
{
    static constexpr char hex[] = "0123456789abcdef";
    std::string out = "decode('";
    out.reserve(bytes.size() * 2 + 16);
    for (unsigned char c : bytes) {
        out += hex[c >> 4];
        out += hex[c & 0x0f];
    }
    out += "', 'hex')";
    return out;
}

// The attachment is larger than max_attachment_size; its text is the failure.
struct AttachmentTooLarge : std::runtime_error
{
    using std::runtime_error::runtime_error;
};

// The whole file, read on the loop: a regular file has no non-blocking read,
// and the request body is one buffer. max_size bounds both the memory and the
// time the loop is held; zero — no bound.
std::string attachment_bytes(const std::filesystem::path& root, const std::string& path,
                             std::size_t max_size)
{
    if (!is_safe_path(path) || path.front() == '/')
        throw std::invalid_argument("invalid attachment path");
    int dir = ::open(root.c_str(), O_DIRECTORY | O_CLOEXEC | O_PATH);
    if (dir < 0)
        throw std::runtime_error("attachment directory unavailable");
    open_how how{};
    how.flags = O_RDONLY | O_CLOEXEC | O_NONBLOCK;
    how.resolve = RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS;
    int fd = ::syscall(SYS_openat2, dir, path.c_str(), &how, sizeof(how));
    ::close(dir);
    if (fd < 0)
        throw std::runtime_error("attachment unavailable");
    auto close_file = [](FILE* stream) { std::fclose(stream); };
    std::unique_ptr<FILE, decltype(close_file)> file(::fdopen(fd, "rb"), close_file);
    if (!file) {
        ::close(fd);
        throw std::runtime_error("attachment unavailable");
    }
    struct stat st{};
    if (::fstat(fd, &st) || !S_ISREG(st.st_mode))
        throw std::runtime_error("attachment is not a regular file");
    auto too_large = [max_size] {
        return AttachmentTooLarge(fmt::format("attachment larger than {} bytes", max_size));
    };
    if (max_size > 0 && static_cast<std::uintmax_t>(st.st_size) > max_size)
        throw too_large();
    std::string bytes;
    bytes.reserve(static_cast<std::size_t>(st.st_size));
    char chunk[65536];
    while (auto n = std::fread(chunk, 1, sizeof(chunk), file.get())) {
        bytes.append(chunk, n);
        if (max_size > 0 && bytes.size() > max_size)   // grew while read
            throw too_large();
    }
    if (std::ferror(file.get()))
        throw std::runtime_error("attachment read failed");
    return bytes;
}

std::string fail_sql(const std::string& id, const std::string& message)
{
    return fmt::format("SELECT http.fail({}, {})", pq_quote_literal(id), pq_quote_literal(message));
}

} // namespace

// ─── Construction ───────────────────────────────────────────────────────────

PGFetch::PGFetch(Application& app, EventLoop& loop)
    : pool_(app.db_pool())
    , log_(app.logger())
    , modules_(app.module_manager())
    , fetch_(loop)
    , timeout_ms_(0)
    , sweep_age_s_(90)
    , sweep_limit_(100)
    , sweep_possible_(false)
    , enabled_(true)
#ifdef PGFETCH_NOTIFY
    , loop_(loop)
    , node_(app.node_id())
#endif
{
    const auto* file_cfg = app.module_config("PGFile");
    files_path_ = app.resolve_path(file_cfg ? file_cfg->value("path", "") : "", "files");
    if (auto* cfg = app.module_config("PGFetch")) {
        if (cfg->contains("timeout") && (*cfg)["timeout"].is_number())
            timeout_ms_ = (*cfg)["timeout"].get<long>() * 1000;
        if (cfg->contains("sweep_age") && (*cfg)["sweep_age"].is_number())
            sweep_age_s_ = (*cfg)["sweep_age"].get<long>();
        if (cfg->contains("sweep_limit") && (*cfg)["sweep_limit"].is_number())
            sweep_limit_ = (*cfg)["sweep_limit"].get<long>();
        if (cfg->contains("max_attachment_size")) {
            const auto& v = (*cfg)["max_attachment_size"];
            if (v.is_number_unsigned())
                max_attachment_size_ = v.get<std::size_t>();
            else
                log_.error("PGFetch: max_attachment_size {} is not a non-negative whole number of bytes, "
                           "the default {} stays", v.dump(), max_attachment_size_);
        }
    }
    if (timeout_ms_ > 0)
        fetch_.set_timeout(timeout_ms_);

    if (sweep_limit_ < 1)
        sweep_limit_ = 100;

    // A request is resent only when nothing can still be carrying it: that
    // needs the moment LISTEN is up (on_ready) and a bounded flight (timeout).
#ifdef APOSTOL_PG_LISTEN_READY
    if (timeout_ms_ > 0) {
        sweep_possible_ = true;
        const long floor_s = timeout_ms_ / 1000 + sweep_age_margin_s;
        if (sweep_age_s_ < floor_s) {
            log_.warn("PGFetch: sweep_age {} s is shorter than timeout + {} s — raised to {} s",
                      sweep_age_s_, sweep_age_margin_s, floor_s);
            sweep_age_s_ = floor_s;
        }
    } else {
        log_.warn("PGFetch: no timeout — a request in flight is unbounded, "
                  "requests whose NOTIFY was lost are not resent");
    }
#else
    log_.warn("PGFetch: libapostol without PgPool listen-ready (APOSTOL_PG_LISTEN_READY) — "
              "requests whose NOTIFY was lost are not resent");
#endif
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

void PGFetch::on_start()
{
    probe();

    auto on_notify_cb = [this](std::string_view ch, std::string_view payload) {
        on_notify(ch, payload);
    };
#ifdef APOSTOL_PG_LISTEN_READY
    pool_.listen("http", std::move(on_notify_cb),
                 [this](std::string_view /*channel*/) { on_listen_ready(); });
#else
    pool_.listen("http", std::move(on_notify_cb));
#endif
}

// A request out on the wire has no outcome yet, and nothing waits for one:
// the shutdown drain counts database queries only, so the process would exit
// with the row in state 1 — never sent again without a lifetime, and with one
// sent twice. It is failed here, as a timeout is: the remote may have
// acted on it, and the message says so. A failure written from on_stop() is
// delivered by the drain that follows; an answer arriving after it is
// dropped (timed_out). A row read once the shutdown has begun is not sent
// (do_query): it stays as the database has it — resent by http.sweep on the
// next start if it has a lifetime, like a request that never reached us.
//
// Path `single` is the opposite on purpose: failing a request
// whose row the database will hand out again would make two outcomes and a
// fail callback beside a repeat under the same idempotency key. Its row stays
// taken, returns by its lease — longer than any flight, so the repeat cannot
// overtake this one — and whoever then holds it writes the outcome. The wait
// for the requests on the wire is busy(); what is still out when the stop
// timeout ends it is left to the lease.

void PGFetch::on_stop()
{
    pool_.unlisten("http");

#ifdef PGFETCH_NOTIFY
    stop_notify();
#endif

    // A snapshot: a settle the pool refuses takes its task out of queue_ (see
    // settle_threw), and the next one must still be failed — the exit is the
    // last chance for each of them.
    std::size_t failed = 0;
    const auto snapshot = queue_;
    for (const auto& task : snapshot) {
#ifdef PGFETCH_NOTIFY
        if (task->row)
            continue;   // stop_notify()
#endif
        if (task->sent && !task->settling && !task->timed_out) {
            task->timed_out = true;
            do_fail(task, "stopped with the request in flight: the remote may have received it, outcome unknown");
            ++failed;
        }
    }
    if (failed > 0)
        log_.warn("PGFetch: stopping with {} request(s) in flight — marked failed, outcome unknown", failed);
}

// ─── probe ──────────────────────────────────────────────────────────────────
//
// The database decides what is sent (http.take) and what is resent
// (http.sweep). A database without them — an older db-platform — gets the
// old reading by id and no resend: the module runs in projects on other pins.

// execute() can throw (epoll registration of a connection or of its reconnect
// timer). The query is then not in the pool and no callback will come
// to lower the flag: left up, the source of a row would never be learnt and no
// probe sent again. Thrown on, as before: the caller decides what a failed
// start is; only the state it would have waited for is not left behind.
void PGFetch::probe()
try {
    probing_ = true;

    // The second column: what path `single` needs besides http.take — the
    // subscriber's side of notify and the conditional outcomes.
    pool_.execute(
        "SELECT to_regprocedure('http.take(uuid)') IS NOT NULL"
        " AND to_regprocedure('http.sweep(interval,integer)') IS NOT NULL,"
        " to_regprocedure('notify.take(bigint,integer)') IS NOT NULL"
        " AND to_regprocedure('http.retake(uuid)') IS NOT NULL"
        " AND to_regprocedure('http.try_create_response(uuid,integer,text,jsonb,bytea)') IS NOT NULL"
        " AND to_regprocedure('http.try_fail(uuid,text)') IS NOT NULL",
        [this](std::vector<PgResult> results) {
            probing_ = false;

            auto yes = [&results](int column) {
                return !results.empty() && results[0].rows() > 0 && results[0].columns() > column &&
                       results[0].value(0, column) != nullptr && results[0].value(0, column)[0] == 't';
            };

            const bool has = yes(0);
            const Source next = has ? Source::take : Source::request;

#ifdef PGFETCH_NOTIFY
            const bool single = has && yes(1);
            if (single != single_possible_) {
                single_possible_ = single;
                if (single)
                    log_.notice("PGFetch: the database has the notify path for http — "
                                "taken up when the channel is single");
            }
#endif

            if (next == source_)
                return;
            source_ = next;

            if (has)
                log_.notice("PGFetch: requests read through http.take; {}",
                            sweep_possible_
                                ? fmt::format("lost NOTIFY resent by http.sweep {} s after LISTEN is up",
                                              sweep_age_s_)
                                : std::string("no resend (see above)"));
            else
                log_.warn("PGFetch: http.take/http.sweep not in the database — requests read by "
                          "http.request(id), requests whose NOTIFY was lost are not resent");
        },
        [this](std::string_view error) {
            probing_ = false;
            next_probe_ = std::chrono::steady_clock::now() + probe_retry;
            // A re-probe (on_listen_ready) of a source already known changes
            // nothing: sending goes on the way it was.
            if (source_ == Source::unknown)
                log_.error("PGFetch: probe for http.take/http.sweep failed ({} request(s) waiting, none sent until "
                           "it answers): {}", queue_.size(), error);
            else
                log_.error("PGFetch: re-probe for http.take/http.sweep failed, still reading through {}: {}",
                           source_ == Source::take ? "http.take" : "http.request", error);
        });
} catch (...) {
    probing_ = false;
    throw;
}

// ─── on_notify / on_listen_ready / enqueue ──────────────────────────────────

void PGFetch::on_notify(std::string_view /*channel*/, std::string_view payload)
{
    // Payload is the request_id (UUID string)
    if (payload.empty())
        return;

    enqueue(std::string(payload));
}

void PGFetch::on_listen_ready()
{
    // Every (re)subscription: whatever was inserted before it may have
    // notified nobody. Once it is older than any flight, sweep hands it out.
    //
    // A probe the pool refuses (epoll) is not passed on: out of here it
    // would reach the listener's I/O handler, which shuts the connection that
    // carries the NOTIFY subscription, and skip the sweep scheduling below. The
    // flag is down; heartbeat() sends the probe again.
    if (!probing_) {
        try {
            probe();
        } catch (const std::exception& e) {
            log_.error("PGFetch: probe for http.take/http.sweep not sent, the pool refused the query: {}",
                       e.what());
        }
    }

    if (!sweep_possible_)
        return;

    // Keep an earlier due sweep: a listener that flaps faster than sweep_age
    // must not push the sweep back forever. What this ready adds is picked up
    // when that sweep completes (see do_sweep).
    const auto now = std::chrono::steady_clock::now();
    ready_at_ = now;
    if (!sweep_due_)
        sweep_due_ = now + std::chrono::seconds(sweep_age_s_);
}

void PGFetch::enqueue(std::string id)
{
    // One task per id: NOTIFY and sweep may both name it, and a task stays in
    // queue_ until remove_task — waiting or in flight, one check covers both.
    for (const auto& t : queue_) {
        if (t->id == id)
            return;
    }

    auto task = std::make_shared<FetchTask>();
    task->id = std::move(id);

    queue_.push_back(std::move(task));
}

// ─── heartbeat ──────────────────────────────────────────────────────────────

void PGFetch::heartbeat(std::chrono::system_clock::time_point /*now*/)
{
    auto now_steady = std::chrono::steady_clock::now();

    if (source_ == Source::unknown && !probing_ && now_steady >= next_probe_)
        probe();

#ifdef PGFETCH_NOTIFY
    if (single_possible_ && !notify_ && !reading_mode_ && now_steady >= next_mode_)
        read_mode();
#endif

    process_queue();
    check_timeouts(now_steady);

    if (sweep_due_ && !sweeping_ && now_steady >= *sweep_due_) {
        if (source_ == Source::take)
            do_sweep();
        else if (source_ == Source::request)
            sweep_due_.reset();
        // Source::unknown — wait for the probe
    }
}

// ─── do_sweep ───────────────────────────────────────────────────────────────

void PGFetch::do_sweep()
{
    sweeping_ = true;
    sweep_started_ = std::chrono::steady_clock::now();

    auto sql = fmt::format(
        "SELECT s::text FROM http.sweep(make_interval(secs => {}), {}) AS s",
        sweep_age_s_, sweep_limit_);

    pool_.execute(sql,
        [this](std::vector<PgResult> results) {
            sweeping_ = false;

            int rows = 0;
            if (!results.empty() && results[0].columns() > 0) {
                rows = results[0].rows();
                for (int i = 0; i < rows; ++i) {
                    const char* id = results[0].value(i, 0);
                    if (id && id[0] != '\0')
                        enqueue(id);
                }
            }

            if (rows > 0)
                log_.notice("PGFetch: http.sweep handed out {} request(s) to resend", rows);

            const auto age = std::chrono::seconds(sweep_age_s_);

            // A full batch — there may be more: again on the next heartbeat.
            // Otherwise done, unless a (re)subscription came too late for this
            // sweep to cover it: its rows were younger than sweep_age.
            if (rows >= sweep_limit_)
                sweep_due_ = std::chrono::steady_clock::now();
            else if (ready_at_ && *ready_at_ + age > sweep_started_)
                sweep_due_ = *ready_at_ + age;
            else
                sweep_due_.reset();
        },
        [this](std::string_view error) {
            sweeping_ = false;
            // Not earlier than the last ready + sweep_age: before that its rows
            // are too young to be handed out and the retry would miss them.
            auto due = std::chrono::steady_clock::now() + sweep_retry;
            if (ready_at_)
                due = std::max(due, *ready_at_ + std::chrono::seconds(sweep_age_s_));
            sweep_due_ = due;
            log_.error("PGFetch: http.sweep failed: {}", error);
        });
}

// ─── process_queue ──────────────────────────────────────────────────────────

// A refused execute in do_query() and do_sweep() is not caught: they are
// reached from heartbeat() only, where an exception ends the helper (a
// timer unwinds the loop), and the rows it leaves in state 1 are sent again by
// http.sweep at the next start. A settle is different: it is also reached from
// the pool's and the fetch client's callbacks, where nothing would undo it.
void PGFetch::process_queue()
{
    // Until the probe answers it is not known how a row is read. The queue
    // waits, with no deadline, however long the probe keeps failing or goes
    // unanswered (a failure line counts what waits; a database that is away
    // leaves no line of ours — nothing arrives then either). Deliberately:
    // reading by http.request instead would send what http.take would close
    // as expired — a request's lifetime is the point — and failing a waiting
    // request needs the very database that is answering with errors. When
    // the probe answers, each waiting row is read as that database reads
    // it: http.take settles it by its lifetime; a database without
    // http.take has no lifetime to break.
    if (source_ == Source::unknown)
        return;

    for (auto& task : queue_) {
        if (!task->in_progress) {
            task->in_progress = true;
            // Deadline from dispatch, not from enqueue: a task may wait for the
            // probe. Timeout + 10s grace (mirrors v1 pattern).
            long effective_timeout = timeout_ms_ > 0 ? timeout_ms_ + 10000 : 60000;
            task->deadline = std::chrono::steady_clock::now()
                           + std::chrono::milliseconds(effective_timeout);
            do_query(task);
        }
    }
}

// ─── do_query ───────────────────────────────────────────────────────────────

void PGFetch::do_query(std::shared_ptr<FetchTask> task)
{
    const bool take = source_ == Source::take;

    // Path `single`: a repeat is read by http.retake — sent before, it may
    // have outlived its lifetime (counted from http.request.datetime, the
    // request's creation, not from this delivery), and is then
    // closed there as outcome unknown with its fail callback (rule 13, R1).
    const char* reader = take ? "http.take" : "http.request";
#ifdef PGFETCH_NOTIFY
    if (task->row && task->row->attempts > 1)
        reader = "http.retake";
#endif

    auto sql = fmt::format(
        "SELECT row_to_json(t)::text FROM ("
        "  SELECT id, type, method, resource, headers,"
        "         encode(content, 'base64') AS content,"
        "         done, fail, agent, profile, command, message, data"
        "  FROM {}({}::uuid)"
        ") t",
        reader,
        pq_quote_literal(task->id));

    pool_.execute(sql,
        // on_result
        [this, task, take, reader](std::vector<PgResult> results) {
            // Timed out while waiting for the row: failed already, not sent.
            if (task->timed_out)
                return;

            // The shutdown has begun: a row read now would go out with nobody
            // left to settle it. Not sent, it stays as the database has it.
            if (modules_.stopped()) {
#ifdef PGFETCH_NOTIFY
                if (task->row) {
                    give_back(task, "unsent: stopping, read after the stop began");
                    return;
                }
#endif
                remove_task(task->id);
                return;
            }

            const bool none = results.empty() || !results[0].ok() ||
                              results[0].rows() == 0 || results[0].columns() == 0;

#ifdef PGFETCH_NOTIFY
            // Nothing to send (closed, by an outcome or by its lifetime): the
            // row of the queue is confirmed with nothing beside it.
            if (none && task->row) {
                log_.debug("PGFetch: request {} is not to be sent — confirmed without a send", task->id);
                task->settling = true;
                settle_single(task, {}, {});
                return;
            }
#endif

            // http.take: no row means do not send — gone, done, failed or
            // expired (take closes that one itself). Not a failure: no
            // http.fail, which would overwrite a done row, and no callback.
            if (none && take) {
                log_.debug("PGFetch: request {} is not to be sent — dropped", task->id);
                remove_task(task->id);
                return;
            }

            if (none) {
                do_fail(task, fmt::format("{}() returned empty result", reader));
                return;
            }

            // Parse the JSON payload from PG
            const char* val = results[0].value(0, 0);
            if (!val || val[0] == '\0') {
                do_fail(task, fmt::format("{}() returned null", reader));
                return;
            }

            try {
                task->payload = nlohmann::json::parse(val);
            } catch (const nlohmann::json::parse_error& e) {
                do_fail(task, fmt::format("JSON parse error: {}", e.what()));
                return;
            }

            do_curl(task);
        },
        // on_exception
        [this, task](std::string_view error) {
            if (task->timed_out)
                return;
            // Nothing was sent: while stopping, leave the row as it is.
            if (modules_.stopped()) {
#ifdef PGFETCH_NOTIFY
                if (task->row) {
                    give_back(task, "unsent: stopping, the request could not be read");
                    return;
                }
#endif
                remove_task(task->id);
                return;
            }
            do_fail(task, fmt::format("PG error: {}", error));
        },
        false,
        // Only reads the row (http.take closes an expired one, which is the
        // same the second time; http.retake closes it through http.try_fail,
        // which lets one caller through): sent again after a lost connection,
        // otherwise a request would fail on a blip before it
        // was sent.
        PgRetry::if_lost);
}

// ─── do_curl ────────────────────────────────────────────────────────────────

void PGFetch::do_curl(std::shared_ptr<FetchTask> task)
{
    const auto& p = task->payload;

    // Extract fields from payload JSON
    std::string url    = p.value("resource", "");
    std::string method = p.value("method", "GET");

    if (url.empty()) {
        do_fail(task, "empty resource URL");
        return;
    }

    const auto fields = p.value("headers", nlohmann::json(nullptr));
    for (const auto& [name, value] : fields.items()) {
        if (::strcasecmp(name.c_str(), "x-attache-file") == 0) {
            if (method != "PUT") {
                do_fail(task, "attachment requires PUT");
                return;
            }
            fetch_attachment(task);
            return;
        }
    }
    std::string content;
    if (p["content"].is_string())
        content = base64_decode(p["content"].get_ref<const std::string&>());
    send_request(task, method, url, fields, std::move(content));
}

void PGFetch::fetch_attachment(std::shared_ptr<FetchTask> task)
{
    auto sql = fmt::format("SELECT row_to_json(a) FROM http.get_s3_attachment({}::uuid) a",
                           pq_quote_literal(task->id));
    pool_.execute(sql, [this, task](std::vector<PgResult> results) {
        if (task->timed_out) return;
        if (modules_.stopped()) {
#ifdef PGFETCH_NOTIFY
            if (task->row) {
                give_back(task, "unsent: stopping before upload");
                return;
            }
#endif
            remove_task(task->id);
            return;
        }
        try {
            if (results.size() != 1 || !results.front().ok() || results.front().rows() != 1)
                throw std::runtime_error("missing attachment");
            auto attachment = nlohmann::json::parse(results.front().value(0, 0));
            auto bytes = attachment_bytes(files_path_, attachment.at("relative_path").get<std::string>(),
                                          max_attachment_size_);
            auto hash = attachment.at("sha256").get<std::string>();
            if (hash.size() != 64 || sha256_hex(bytes) != hash)
                throw std::runtime_error("attachment digest mismatch");
            auto url = attachment.at("resource").get<std::string>();
            const auto& fields = attachment.at("headers");
            if ((!url.starts_with("https://") && !url.starts_with("http://")) || !fields.is_object())
                throw std::runtime_error("invalid attachment destination");
            send_request(task, "PUT", url, fields, std::move(bytes));
        } catch (const AttachmentTooLarge& e) {
            do_fail(task, e.what());
        } catch (const std::exception&) {
            do_fail(task, "attachment unavailable");
        }
    }, [this, task](std::string_view) {
        if (!task->timed_out) do_fail(task, "attachment lookup failed");
    }, true);
}

void PGFetch::send_request(std::shared_ptr<FetchTask> task, const std::string& method,
                           const std::string& url, const nlohmann::json& fields, std::string content)
{
    std::vector<std::pair<std::string, std::string>> headers;
    if (fields.is_object()) {
        for (const auto& [name, value] : fields.items()) {
            if (value.is_string() && ::strcasecmp(name.c_str(), "x-attache-file") != 0)
                headers.emplace_back(name, value.get<std::string>());
        }
    }

    task->sent = true;
    fetch_.request(method, url, content, headers,
        // on_done
        [this, task](FetchResponse resp) {
            // The deadline or the stop came first: failure is reported,
            // callback made.
            if (task->timed_out) {
                log_.warn("PGFetch: request {} answered {} after {} — response dropped",
                          task->id, resp.status_code,
                          modules_.stopped() ? "the stop" : "its deadline");
                return;
            }
            do_done(task, resp);
        },
        // on_error
        [this, task](std::string_view error) {
            if (task->timed_out)
                return;
            do_fail(task, fmt::format("fetch error: {}", error));
        });
}

// ─── callbacks ──────────────────────────────────────────────────────────────

std::optional<std::string> PGFetch::callback_ident(std::string_view name)
{
    if (name.empty() || name.find('\0') != std::string_view::npos)
        return std::nullopt;

    const auto dot = name.find('.');
    if (dot == std::string_view::npos)
        return std::nullopt;

    const auto schema = name.substr(0, dot);
    const auto func   = name.substr(dot + 1);
    if (schema.empty() || func.empty() || func.find('.') != std::string_view::npos)
        return std::nullopt;

    return quote_ident(schema) + "." + quote_ident(func);
}

std::string PGFetch::callback_of(const FetchTask& task, const char* key) const
{
    const auto& p = task.payload;
    if (p.is_object() && p.contains(key) && p[key].is_string())
        return p[key].get<std::string>();
    return {};
}

// ─── do_done ────────────────────────────────────────────────────────────────
//
// The response and the done callback go in one query — one transaction: a
// callback that throws takes the response down with it, and the request is
// then stored again on its own and marked failed with the reason. Stored
// with state 2 while the callback's work was lost, it would look delivered.

// A throw out of the pool's execute() (epoll: nothing of the query is left in
// the pool, no callback comes) would leave a settling task in queue_ for the
// life of the process: its deadline is off, enqueue() refuses its id and
// http.sweep's resend of it is dropped. It is taken out here, as `lost` does
// for a store that failed — the row stays as the database has it, and a
// request with a lifetime is sent again by http.sweep. Not passed on: the
// callers are the pool's own handlers (an exception out of one leaves
// PgPool::on_io before dispatch_queue() and rearm_io()), fetch callbacks and
// loops over queue_.
//
// Only the pool's refusal is caught (settle_guarded). An exception from
// building the statement is not a refusal: taken for one, the task would go
// and http.sweep would send the request again for a response that could not
// even be put together.
void PGFetch::do_done(std::shared_ptr<FetchTask> task, const FetchResponse& resp)
{
#ifdef PGFETCH_NOTIFY
    if (task->row) {
        done_single(std::move(task), resp);
        return;
    }
#endif

    task->settling = true;

    // Build response headers JSON
    auto resp_headers_json = headers_to_json(resp.headers);

    // Store response via http.create_response(id, status, status_text, headers, body)
    // body parameter is bytea — the bytes as they came, hex-encoded
    auto body_sql = resp.body.empty()
        ? std::string("null")
        : bytea_sql(resp.body);

    auto store_sql = fmt::format(
        "SELECT http.create_response({}, {}, {}, {}::jsonb, {})",
        pq_quote_literal(task->id),
        resp.status_code,
        pq_quote_literal(std::string(status_text(
            static_cast<HttpStatus>(resp.status_code)))),
        pq_quote_literal(resp_headers_json),
        body_sql);

    auto finish = [this, task](std::vector<PgResult>) { remove_task(task->id); };
    auto lost   = [this, task](std::string_view error) {
        log_.error("PGFetch: request {}: response not stored: {}", task->id, error);
        remove_task(task->id);
    };

    // quiet: every store below carries the response as the far end sent it —
    // all headers and the whole body (hex, trivially decoded). Such bodies hold
    // credentials: an OAuth access_token, Stripe's PaymentIntent client_secret,
    // an OCPI partner's token from /credentials. PgPool logs statement text, and
    // a dedicated postgres.log keeps it at debug.
    //
    // Every store below is sent again after a lost connection: a
    // repeat of one that committed stops on http.response's primary key and
    // rolls back whole. Not repeated, a store lost before its commit would
    // leave the request in state 1 — and one with a lifetime (expire) for
    // http.sweep to send out a second time.
    const auto done_func = callback_of(*task, "done");
    if (done_func.empty()) {
        settle_guarded(task, [&] {
            pool_.execute(store_sql, finish, lost, /*quiet=*/true, PgRetry::if_lost);
        });
        return;
    }

    const auto ident = callback_ident(done_func);
    if (!ident) {
        auto msg = fmt::format("done callback '{}' is not a function name — not called", done_func);
        log_.error("PGFetch: request {}: {}", task->id, msg);
        const auto both = store_sql + "; " + fail_sql(task->id, msg);
        settle_guarded(task, [&] {
            pool_.execute(both, finish, lost, /*quiet=*/true, PgRetry::if_lost);
        });
        return;
    }

    auto sql = fmt::format("{}; SELECT {}({})", store_sql, *ident, pq_quote_literal(task->id));

    // With the callback in the same transaction, the key also keeps it from
    // running twice, and the handler below only logs (its store hits the same
    // key). Not repeated, the handler would mark failed a request that may
    // have been delivered.
    settle_guarded(task, [&] {
        pool_.execute(sql, finish,
            [this, task, store_sql, done_func, finish, lost](std::string_view error) {
                auto msg = fmt::format("response and done callback {} rolled back: {}",
                                       done_func, error);
                log_.error("PGFetch: request {}: {}", task->id, msg);
                const auto both = store_sql + "; " + fail_sql(task->id, msg);
                settle_guarded(task, [&] {
                    pool_.execute(both, finish, lost, /*quiet=*/true, PgRetry::if_lost);
                });
            },
            /*quiet=*/true, PgRetry::if_lost);
    });
}

// ─── do_fail ────────────────────────────────────────────────────────────────
//
// Marking the request failed (state 3) and the fail callback go in one
// transaction, as in do_done: a callback that throws is named in the error.

// Same as do_done: the pool's refusal takes the task out of queue_ and is not
// passed on.
void PGFetch::do_fail(std::shared_ptr<FetchTask> task, std::string_view message)
{
#ifdef PGFETCH_NOTIFY
    if (task->row) {
        fail_single(std::move(task), message);
        return;
    }
#endif

    task->settling = true;

    const std::string msg(message);
    const auto mark_sql = fail_sql(task->id, msg);

    auto finish = [this, task](std::vector<PgResult>) { remove_task(task->id); };
    auto lost   = [this, task](std::string_view error) {
        log_.error("PGFetch: request {}: failure not stored: {}", task->id, error);
        remove_task(task->id);
    };

    const auto fail_func = callback_of(*task, "fail");
    if (fail_func.empty()) {
        settle_guarded(task, [&] { pool_.execute(mark_sql, finish, lost); });
        return;
    }

    const auto ident = callback_ident(fail_func);
    if (!ident) {
        auto why = fmt::format("{}; fail callback '{}' is not a function name — not called", msg, fail_func);
        log_.error("PGFetch: request {}: {}", task->id, why);
        const auto failed = fail_sql(task->id, why);
        settle_guarded(task, [&] { pool_.execute(failed, finish, lost); });
        return;
    }

    auto sql = fmt::format("{}; SELECT {}({}, {})", mark_sql, *ident,
                           pq_quote_literal(task->id), pq_quote_literal(msg));

    settle_guarded(task, [&] {
        pool_.execute(sql, finish,
            [this, task, msg, fail_func, finish, lost](std::string_view error) {
                auto why = fmt::format("{}; fail callback {} rolled back: {}", msg, fail_func, error);
                log_.error("PGFetch: request {}: {}", task->id, why);
                const auto failed = fail_sql(task->id, why);
                settle_guarded(task, [&] { pool_.execute(failed, finish, lost); });
            });
    });
}

// Takes the task out of queue_: a loop over queue_ that calls do_done/do_fail
// must go over a copy (on_stop, check_timeouts do).
void PGFetch::settle_threw(const std::shared_ptr<FetchTask>& task, std::string_view what)
{
    // Out first: the log line allocates, and under the pressure that made the
    // pool refuse it may throw too — the task must not depend on it.
    remove_task(task->id);
    log_.error("PGFetch: request {}: could not be settled — no query sent, the row stays as the "
               "database has it: {}", task->id, what);
}

// Runs @p send — one `pool_.execute(...)` of a settle: a refusal (epoll,
// nothing of the query stays in the pool, no callback comes) takes the task out
// of queue_ instead of leaving it settling for the life of the process. Caught
// around the call only, whatever builds its arguments is the caller's own.
//
// The call stays written out at every site, not forwarded through a wrapper
// that takes the arguments: the statement inventory check reads each
// `<obj>.execute(` and its `quiet` argument by position — a forwarding
// template is one call with `std::forward<Args>(args)...`, which it takes for
// plain, and every response store (credentials in headers and body) would
// leave its inventory.
template <typename Send>
void PGFetch::settle_guarded(const std::shared_ptr<FetchTask>& task, Send&& send)
{
    try {
        send();
    } catch (const std::exception& e) {
        settle_threw(task, e.what());
    }
}

#ifdef PGFETCH_NOTIFY

// ─── path single: the mode ──────────────────────────────────────────────────
//
// Read until the channel is single; from then on the subscriber stays for the
// life of the module. A channel returned to legacy still has rows to bring to
// their end, and notify.send alone decides which path a new request takes —
// the LISTEN on "http" serves the other one meanwhile.
//
// The lease of the channel must outlast a flight (rule 13, R3): a row whose
// lease runs out is handed to another sender, and the repeat would go out
// beside the request still on the wire, under the same idempotency key. The
// flight is bounded by timeout + 10 s (the task deadline); the lease counts
// from the take, and the producer's transaction (20 s) lies before it —
// the same margin as the sweep age. Short of it the path is not taken up.

void PGFetch::read_mode()
try {
    reading_mode_ = true;
    next_mode_ = std::chrono::steady_clock::now() + mode_every;

    pool_.execute(
        "SELECT mode, extract(epoch FROM lease)::bigint FROM notify.channel_policy('http')",
        [this](std::vector<PgResult> results) {
            reading_mode_ = false;

            if (notify_ || modules_.stopped())
                return;

            // No row: no channel http — nothing but the path legacy.
            if (results.empty() || !results[0].ok() || results[0].rows() == 0 || results[0].columns() < 2)
                return;

            const char* mode = results[0].value(0, 0);
            if (mode == nullptr || std::string_view(mode) != "single")
                return;

            const char* lease = results[0].value(0, 1);
            const long lease_s = lease != nullptr ? std::strtol(lease, nullptr, 10) : 0;
            const long floor_s = timeout_ms_ / 1000 + sweep_age_margin_s;

            // Read again every mode_every: said as an error once per lease
            // value, then quietly, until the lease or the mode changes.
            const bool first = lease_s != refused_lease_;
            if (timeout_ms_ <= 0 || lease_s < floor_s)
                refused_lease_ = lease_s;

            if (timeout_ms_ <= 0) {
                const auto why = std::string_view("no timeout — a request in flight is unbounded, no lease covers it");
                if (first)
                    log_.error("PGFetch: the channel http is single, its path is not taken up: {}", why);
                else
                    log_.debug("PGFetch: the channel http is single, its path is not taken up: {}", why);
                return;
            }
            if (lease_s < floor_s) {
                const auto why = fmt::format("lease {} s is shorter than timeout + {} s ({} s) — a repeat would go "
                                             "out beside a request on the wire", lease_s, sweep_age_margin_s, floor_s);
                if (first)
                    log_.error("PGFetch: the channel http is single, its path is not taken up: {}", why);
                else
                    log_.debug("PGFetch: the channel http is single, its path is not taken up: {}", why);
                return;
            }

            start_notify();
        },
        [this](std::string_view error) {
            reading_mode_ = false;
            log_.error("PGFetch: the mode of the channel http is not read: {}", error);
        });
} catch (...) {
    reading_mode_ = false;
    throw;
}

void PGFetch::start_notify()
{
    db_platform::NotifySubscriber::Options options;
    options.channel     = "http";
    options.node        = node_;
    options.application = "PGFetch";
    options.role        = "helper";

    notify_ = std::make_unique<db_platform::NotifySubscriber>(pool_, loop_, log_, std::move(options),
        [this](const db_platform::NotifyRow& row) { on_row(row); });

    log_.notice("PGFetch: the channel http is single — requests are taken from notify.queue");
    notify_->start();
}

// ─── path single: a row ─────────────────────────────────────────────────────

void PGFetch::on_row(const db_platform::NotifyRow& row)
{
    if (modules_.stopped()) {
        notify_->refuse(row, "unsent: stopping, taken after the stop began");
        return;
    }

    // The payload is the request id (http.ft_request_after_insert).
    const std::string& id = row.payload;
    if (id.empty()) {
        notify_->refuse(row, "unsent: the row carries no request id");
        return;
    }

    // The same request handed out again while this module still has it — its
    // lease ran out under a flight or a settle that took too long. The token
    // of the old delivery is not current: whatever outcome is written here
    // goes out under the new one.
    for (const auto& t : queue_) {
        if (t->id == id) {
            log_.warn("PGFetch: request {} delivered again (attempt {}) while still here — "
                      "its outcome goes out under the new delivery", id, row.attempts);
            t->row = row;
            return;
        }
    }

    auto task = std::make_shared<FetchTask>();
    task->id  = id;
    task->row = row;

    queue_.push_back(std::move(task));
}

// ─── path single: the outcome ───────────────────────────────────────────────
//
// As on the path legacy, the outcome and the producer's callback are one
// transaction — and the confirmation joins them (notify.ack, last): under a
// token that is not current the whole of it is rolled back. The outcome is
// written only into an open request (http.try_create_response, http.try_fail):
// a closed one — by another sender, or by its lifetime — gets nothing, and its
// callback is not called. A failure here is the transport's end with the
// row, as the producer's own repeat expects it (rule 13, R2): the fail
// callback is called and the row confirmed, never handed out again.

void PGFetch::done_single(std::shared_ptr<FetchTask> task, const FetchResponse& resp)
{
    task->settling = true;

    auto resp_headers_json = headers_to_json(resp.headers);
    auto body_sql = resp.body.empty()
        ? std::string("null")
        : bytea_sql(resp.body);

    const auto id = pq_quote_literal(task->id);
    const auto store = fmt::format(
        "http.try_create_response({}, {}, {}, {}::jsonb, {})",
        id,
        resp.status_code,
        pq_quote_literal(std::string(status_text(
            static_cast<HttpStatus>(resp.status_code)))),
        pq_quote_literal(resp_headers_json),
        body_sql);

    const auto done_func = callback_of(*task, "done");
    if (done_func.empty()) {
        settle_single(std::move(task), "SELECT " + store, {});
        return;
    }

    const auto ident = callback_ident(done_func);
    if (!ident) {
        auto msg = fmt::format("done callback '{}' is not a function name — not called", done_func);
        log_.error("PGFetch: request {}: {}", task->id, msg);
        settle_single(std::move(task),
                      fmt::format("SELECT http.fail({}, {}) FROM {} AS t(ok) WHERE t.ok", id,
                                  pq_quote_literal(msg), store),
                      {});
        return;
    }

    // A callback that throws takes the response down with it; the request is
    // then stored with the reason and marked failed — again only if open — so
    // that it does not look delivered.
    auto sql = fmt::format("SELECT {}({}) FROM {} AS t(ok) WHERE t.ok", *ident, id, store);

    // Copied first: the task is moved into the call beside the fallback.
    const std::string rid = task->id;
    settle_single(std::move(task), std::move(sql),
        [this, rid, id, store, done_func](std::string_view error) {
            auto msg = fmt::format("response and done callback {} rolled back: {}", done_func, error);
            log_.error("PGFetch: request {}: {}", rid, msg);
            return fmt::format("SELECT http.fail({}, {}) FROM {} AS t(ok) WHERE t.ok", id,
                               pq_quote_literal(msg), store);
        });
}

void PGFetch::fail_single(std::shared_ptr<FetchTask> task, std::string_view message)
{
    task->settling = true;

    const std::string msg(message);
    const auto id = pq_quote_literal(task->id);

    const auto fail_func = callback_of(*task, "fail");
    if (fail_func.empty()) {
        settle_single(std::move(task), fmt::format("SELECT http.try_fail({}, {})", id, pq_quote_literal(msg)), {});
        return;
    }

    const auto ident = callback_ident(fail_func);
    if (!ident) {
        auto why = fmt::format("{}; fail callback '{}' is not a function name — not called", msg, fail_func);
        log_.error("PGFetch: request {}: {}", task->id, why);
        settle_single(std::move(task), fmt::format("SELECT http.try_fail({}, {})", id, pq_quote_literal(why)), {});
        return;
    }

    auto sql = fmt::format("SELECT {}({}, {}) FROM http.try_fail({}, {}) AS t(ok) WHERE t.ok",
                           *ident, id, pq_quote_literal(msg), id, pq_quote_literal(msg));

    const std::string rid = task->id;
    settle_single(std::move(task), std::move(sql),
        [this, rid, id, msg, fail_func](std::string_view error) {
            auto why = fmt::format("{}; fail callback {} rolled back: {}", msg, fail_func, error);
            log_.error("PGFetch: request {}: {}", rid, why);
            return fmt::format("SELECT http.try_fail({}, {})", id, pq_quote_literal(why));
        });
}

// The first send goes through the subscriber, which takes the row off its
// list. The subscriber does not send again after a lost connection, and a
// failure there may be either that or a statement that failed: the same
// statement is sent once more by the module itself, on a pool that resends
// after a lost connection — committed the first time, it is refused by the
// confirmation (NT409) and changes nothing. Failing again, it is a statement
// that fails: its fallback, if it has one, is written instead.
void PGFetch::settle_single(std::shared_ptr<FetchTask> task, std::string sql, Fallback fallback)
{
    task->settling = true;
    const auto row = *task->row;

    if (!notify_) {
        settle_again(std::move(task), row, std::move(sql), std::move(fallback), false);
        return;
    }

    auto on_done = [this, task](std::vector<PgResult>) { remove_task(task->id); };
    auto on_fail = [this, task, row, sql, fallback](std::string_view error, bool stale) {
        if (stale) {
            settle_stale(task, row, sql, fallback);
            return;
        }
        log_.warn("PGFetch: request {}: outcome and confirmation not written ({}) — sent again", task->id, error);
        settle_again(task, row, sql, fallback, false);
    };

    // quiet: the statement carries the response as the far end sent it (see do_done).
    settle_guarded(task, [&] {
        notify_->complete(row, sql, std::move(on_done), std::move(on_fail), /*quiet=*/true);
    });
}

void PGFetch::settle_again(std::shared_ptr<FetchTask> task, db_platform::NotifyRow row, std::string sql,
                           Fallback fallback, bool last)
{
    auto statement = db_platform::NotifySubscriber::ack_sql(row, sql);

    auto on_result = [this, task, row, sql, fallback, last](std::vector<PgResult> results) {
        const auto bad = std::find_if(results.begin(), results.end(),
            [](const PgResult& r) { return !r.ok(); });

        if (bad == results.end()) {
            remove_task(task->id);
            return;
        }

        if (std::string_view(bad->sqlstate()) == "NT409") {
            settle_stale(task, row, sql, fallback);
            return;
        }

        const std::string error(bad->error_message());
        if (!last && fallback) {
            settle_again(task, row, fallback(error), {}, true);
            return;
        }

        // Delivered again to this module while the last send was out: the
        // row is held under the new token now, and given up here it would sit
        // in the subscriber until its lease — written under the new one.
        if (task->row && task->row->token != row.token) {
            settle_stale(task, row, sql, fallback);
            return;
        }

        log_.error("PGFetch: request {}: outcome not written, its row returns by the lease: {}", task->id, error);
        remove_task(task->id);
    };

    settle_guarded(task, [&] {
        pool_.execute(std::move(statement), std::move(on_result), {}, /*quiet=*/true, PgRetry::if_lost);
    });
}

// NT409: what was sent with the confirmation is rolled back. Either an
// earlier send of this very outcome committed (a resend after a lost
// connection), or the row went to another sender, which writes its own —
// or, delivered again meanwhile, it is this module's under a new token.
void PGFetch::settle_stale(std::shared_ptr<FetchTask> task, const db_platform::NotifyRow& row,
                           std::string sql, Fallback fallback)
{
    if (task->row && task->row->token != row.token) {
        log_.notice("PGFetch: request {}: delivered again meanwhile — the outcome goes out under the new delivery",
                    task->id);
        settle_single(std::move(task), std::move(sql), std::move(fallback));
        return;
    }

    log_.warn("PGFetch: request {}: the row is not this delivery's any more — the outcome written here is "
              "rolled back (written already, or by the sender that holds the row now)", task->id);
    remove_task(task->id);
}

// A row read but not sent, given back: notify.nack with a reason that starts
// with `unsent:`. On its first delivery the row goes back to the queue
// whatever max_attempts says — nothing left — and another sender takes it; on
// a repeat (the first may have gone out) http.abandon closes it as outcome
// unknown, with the fail callback. Any other reason reads as outcome unknown.
void PGFetch::give_back(const std::shared_ptr<FetchTask>& task, std::string_view reason)
{
    if (notify_ && task->row)
        settle_guarded(task, [&] { notify_->refuse(*task->row, reason); });
    remove_task(task->id);
}

// ─── path single: the stop ──────────────────────────────────────────────────

void PGFetch::on_stopping()
{
    if (!notify_)
        return;

    // Not chosen as an addressee any more, nothing new taken.
    notify_->drain();

    // Rows read in and waiting for the heartbeat that would send them — it is
    // not called from here on: given back, unsent.
    std::vector<std::shared_ptr<FetchTask>> waiting;
    for (const auto& t : queue_) {
        if (t->row && !t->in_progress)
            waiting.push_back(t);
    }
    for (const auto& t : waiting)
        give_back(t, "unsent: stopping, not sent yet");
}

// A request on the wire: its outcome is the far end's, and the stop waits for
// it (up to process.stop_timeout; curl ends it by the timeout). Both paths —
// on the path legacy an answer that comes in time is stored as such instead of
// "stopped with the request in flight".
bool PGFetch::busy() const
{
    return std::any_of(queue_.begin(), queue_.end(), [](const auto& t) {
        return t->sent && !t->settling && !t->timed_out;
    });
}

// The subscriber is not stopped by NotifySubscriber::stop(): that gives back
// every row still with the module, the ones on the wire too, and the next
// sender would repeat them at once, beside the flight (R3). Here a row on the
// wire stays taken and returns by its lease; one read and not sent is given
// back; the subscriber is deregistered — in one batch on the listener, as the
// subscriber does it (the pool's connections may be held by work that hangs).
void PGFetch::stop_notify()
{
    if (!notify_)
        return;

    const int number = notify_->number();

    std::string sql;
    if (number != 0)
        sql += fmt::format("SELECT notify.drain({}); ", number);

    std::size_t left = 0;
    std::size_t refused = 0;
    const auto snapshot = queue_;
    for (const auto& task : snapshot) {
        if (!task->row)
            continue;

        if (task->sent) {
            // Its answer, if one comes now, is dropped (timed_out): the row is
            // still taken under this token and the next holder sends it again.
            if (!task->settling && !task->timed_out) {
                task->timed_out = true;
                ++left;
            }
            continue;
        }

        // Its confirmation is on the way: left alone.
        if (task->settling)
            continue;

        sql += fmt::format(
            "DO $pgfetch$ BEGIN PERFORM notify.nack({}, {}, 'unsent: stopping, not sent'); "
            "EXCEPTION WHEN SQLSTATE 'NT409' THEN NULL; END $pgfetch$; ",
            task->row->id, task->row->token);
        ++refused;
        remove_task(task->id);
    }

    if (number != 0)
        sql += fmt::format("SELECT notify.unsubscribe({})", number);

    if (left > 0)
        log_.warn("PGFetch: stopping with {} request(s) in flight — not failed: each returns by its lease "
                  "and is sent again under the same headers", left);

    if (!sql.empty()) {
        log_.notice("PGFetch: subscriber {} of http stopping — {} unsent row(s) given back, deregistering",
                    number, refused);
        try {
            pool_.listener_execute(std::move(sql),
                [this](std::vector<PgResult> results) {
                    const auto bad = std::find_if(results.begin(), results.end(),
                        [](const PgResult& r) { return !r.ok(); });
                    if (bad != results.end())
                        log_.error("PGFetch: the subscriber of http did not stop cleanly: {}", bad->error_message());
                },
                {}, /*quiet=*/false);
        } catch (const std::exception& e) {
            // The rows return by their lease, the subscriber is forgotten by
            // its heartbeat: nothing here outlives the process.
            log_.error("PGFetch: the subscriber of http not deregistered, the pool refused: {}", e.what());
        }
    }

    notify_.reset();
}

#endif // PGFETCH_NOTIFY

// ─── check_timeouts ─────────────────────────────────────────────────────────

void PGFetch::check_timeouts(std::chrono::steady_clock::time_point now)
{
    // Collected first: a settle the pool refuses takes its task out of queue_.
    std::vector<std::shared_ptr<FetchTask>> due;
    for (auto& task : queue_) {
        // A task already settling is being stored or failed: failing it
        // again would race that query on another connection.
        if (task->in_progress && !task->settling && !task->timed_out && now >= task->deadline)
            due.push_back(task);
    }

    for (auto& task : due) {
        task->timed_out = true;
        do_fail(task, "request timeout");
    }
}

// ─── remove_task ────────────────────────────────────────────────────────────

void PGFetch::remove_task(const std::string& id)
{
    queue_.erase(
        std::remove_if(queue_.begin(), queue_.end(),
            [&id](const auto& t) { return t->id == id; }),
        queue_.end());
}

} // namespace apostol

#endif // WITH_POSTGRESQL
