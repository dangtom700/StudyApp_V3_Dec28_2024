#include "comparison.hpp"
#include "sql_utils.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <map>
#include <mutex>
#include <set>
#include <sqlite3.h>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace comparison
{
    namespace
    {
        // One article's tokens as (token index, weight) pairs; token strings
        // are interned once so the hot loop never hashes a string.
        using SparseVector = std::vector<std::pair<int, double>>;
        // A posting: (article index, that article's plain weight for the token).
        using Postings = std::vector<std::vector<std::pair<int, double>>>;
        // One scored pair for the writer: (target article index, score).
        using Row = std::pair<int, double>;

        // How far the workers may run ahead of the writer, in source articles.
        // Bounds memory: each pending source holds at most one Row per article.
        constexpr int kWindowPerThread = 16;

        unsigned resolve_threads(int requested)
        {
            if (requested > 0)
                return static_cast<unsigned>(requested);
            unsigned hw = std::thread::hardware_concurrency();
            return hw > 1 ? hw - 1 : 1; // leave one core for the writer
        }
    }

    void compute(const std::filesystem::path &db_path, const Config &config)
    {
        sqlite3 *db = sql_utils::open(db_path.string());

        if (config.incremental)
        {
            sql_utils::execute(db, R"(
                CREATE TABLE IF NOT EXISTS comparison (
                    source_id TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    distance  REAL NOT NULL CHECK(distance > 0.0),
                    PRIMARY KEY (source_id, target_id)
                ) WITHOUT ROWID;
            )");
        }
        else
        {
            sql_utils::execute(db, "DROP TABLE IF EXISTS comparison;");
            sql_utils::execute(db, R"(
                CREATE TABLE comparison (
                    source_id TEXT NOT NULL,
                    target_id TEXT NOT NULL,
                    distance  REAL NOT NULL CHECK(distance > 0.0),
                    PRIMARY KEY (source_id, target_id)
                ) WITHOUT ROWID;
            )");
        }
        sql_utils::execute(db, R"(
            CREATE TABLE IF NOT EXISTS comparison_seen (
                file_id TEXT PRIMARY KEY
            );
        )");
        if (!config.incremental)
            sql_utils::execute(db, "DELETE FROM comparison_seen;");

        std::map<std::string, std::unordered_map<std::string, std::pair<int, double>>> by_file;
        sqlite3_stmt *select_stmt = sql_utils::prepare(db, "SELECT file_id, token, frequency, weight FROM relation_distance_filtered;");
        while (sqlite3_step(select_stmt) == SQLITE_ROW)
        {
            std::string file_id(reinterpret_cast<const char *>(sqlite3_column_text(select_stmt, 0)));
            std::string token(reinterpret_cast<const char *>(sqlite3_column_text(select_stmt, 1)));
            int freq = sqlite3_column_int(select_stmt, 2);
            double weight = sqlite3_column_double(select_stmt, 3);
            by_file[file_id][token] = {freq, weight};
        }
        sqlite3_finalize(select_stmt);

        std::set<std::string> seen_ids;
        if (config.incremental)
        {
            sqlite3_stmt *seen_stmt = sql_utils::prepare(db, "SELECT file_id FROM comparison_seen;");
            while (sqlite3_step(seen_stmt) == SQLITE_ROW)
                seen_ids.insert(std::string(reinterpret_cast<const char *>(sqlite3_column_text(seen_stmt, 0))));
            sqlite3_finalize(seen_stmt);
        }

        // Sorted (std::map order), so emitting targets by index inserts rows
        // in primary-key order and SQLite only ever appends to its B-tree.
        std::vector<std::string> file_ids;
        for (const auto &[file_id, _] : by_file)
            file_ids.push_back(file_id);
        const int n = static_cast<int>(file_ids.size());

        std::vector<char> is_new(n, 0);
        int new_count = 0;
        for (int i = 0; i < n; ++i)
            if (seen_ids.find(file_ids[i]) == seen_ids.end())
            {
                is_new[i] = 1;
                ++new_count;
            }

        if (config.incremental && new_count == 0)
        {
            sqlite3_close(db);
            return;
        }

        std::unordered_map<std::string, double> tfidf_by_word;
        sqlite3_stmt *tfidf_stmt = sql_utils::prepare(db, "SELECT word, tf_idf FROM tf_idf;");
        while (sqlite3_step(tfidf_stmt) == SQLITE_ROW)
        {
            std::string word(reinterpret_cast<const char *>(sqlite3_column_text(tfidf_stmt, 0)));
            tfidf_by_word[word] = sqlite3_column_double(tfidf_stmt, 1);
        }
        sqlite3_finalize(tfidf_stmt);

        // Intern tokens and build, per article, its TF-IDF-boosted vector (the
        // source side of a score) and postings of its plain weights (the
        // target side). Boost per V2's apply_tfidf (recommend.hpp:272-277):
        // boosted[token] = weight + tf_idf[token]/frequency[token].
        std::unordered_map<std::string, int> token_index;
        std::vector<SparseVector> boosted(n);
        Postings postings_all;
        Postings postings_new; // targets that are new: all an old source needs in incremental mode
        for (int i = 0; i < n; ++i)
        {
            for (const auto &[token, freq_weight] : by_file[file_ids[i]])
            {
                auto [it, inserted] = token_index.emplace(token, static_cast<int>(token_index.size()));
                int t = it->second;
                if (inserted)
                {
                    postings_all.emplace_back();
                    postings_new.emplace_back();
                }
                int freq = freq_weight.first;
                double weight = freq_weight.second;
                auto tf = tfidf_by_word.find(token);
                double boost = (tf != tfidf_by_word.end() && freq > 0) ? weight + (tf->second / static_cast<double>(freq)) : weight;
                boosted[i].emplace_back(t, boost);
                postings_all[t].emplace_back(i, weight);
                if (is_new[i])
                    postings_new[t].emplace_back(i, weight);
            }
        }
        by_file.clear();
        tfidf_by_word.clear();

        // Score is intentionally asymmetric: target's plain weight times
        // source's TF-IDF-boosted weight, summed over shared tokens --
        // verified directly against real data that score(A,B) != score(B,A),
        // so both directions are computed and stored explicitly. Computed
        // here as a sparse product: walk the source's tokens and add into
        // every target holding that token, so pairs with no token in common
        // cost nothing.
        auto score_source = [&](int s, std::vector<double> &acc) {
            // In incremental mode an old source only pairs with new targets
            // (old-old pairs are already stored); a new source pairs with all.
            const bool all_targets = !config.incremental || is_new[s];
            const Postings &postings = all_targets ? postings_all : postings_new;
            for (const auto &[t, b] : boosted[s])
                for (const auto &[target, w] : postings[t])
                    acc[target] += w * b;

            std::vector<Row> rows;
            for (int target = 0; target < n; ++target)
            {
                double score = acc[target];
                if (score == 0.0)
                    continue;
                acc[target] = 0.0;
                if (target == s || score <= 0.0 || score < config.comparison_score_threshold)
                    continue;
                rows.emplace_back(target, score);
            }
            return rows;
        };

        const unsigned threads = resolve_threads(config.threads);
        std::vector<std::vector<Row>> results(n);
        std::vector<char> ready(n, 0);
        std::mutex mutex;
        std::condition_variable result_ready, window_open;
        std::atomic<int> next_source{0};
        int written = 0; // sources the writer has consumed; guarded by mutex
        const int window = static_cast<int>(threads) * kWindowPerThread;

        auto worker = [&]() {
            std::vector<double> acc(n, 0.0);
            for (int s = next_source++; s < n; s = next_source++)
            {
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    window_open.wait(lock, [&] { return s < written + window; });
                }
                std::vector<Row> rows = score_source(s, acc);
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    results[s] = std::move(rows);
                    ready[s] = 1;
                }
                result_ready.notify_all();
            }
        };

        std::printf("  Comparing %d articles (%d new) on %u threads\n", n, new_count, threads);
        std::fflush(stdout);

        sqlite3_stmt *insert_stmt = sql_utils::prepare(db, "INSERT OR REPLACE INTO comparison (source_id, target_id, distance) VALUES (?, ?, ?);");
        sql_utils::execute(db, "BEGIN TRANSACTION;");

        std::vector<std::thread> pool;
        pool.reserve(threads);
        for (unsigned i = 0; i < threads; ++i)
            pool.emplace_back(worker);

        // The writer: this thread alone talks to SQLite, consuming sources in
        // index order so rows arrive in primary-key order.
        long long rows_written = 0;
        int next_report = 1;
        for (int s = 0; s < n; ++s)
        {
            std::vector<Row> rows;
            {
                std::unique_lock<std::mutex> lock(mutex);
                result_ready.wait(lock, [&] { return ready[s] != 0; });
                rows = std::move(results[s]);
                results[s].clear();
                results[s].shrink_to_fit();
            }
            const std::string &source_id = file_ids[s];
            for (const auto &[target, score] : rows)
            {
                sqlite3_bind_text(insert_stmt, 1, source_id.c_str(), -1, SQLITE_STATIC);
                sqlite3_bind_text(insert_stmt, 2, file_ids[target].c_str(), -1, SQLITE_STATIC);
                sqlite3_bind_double(insert_stmt, 3, score);
                sqlite3_step(insert_stmt);
                sqlite3_reset(insert_stmt);
            }
            rows_written += static_cast<long long>(rows.size());
            {
                std::lock_guard<std::mutex> lock(mutex);
                written = s + 1;
            }
            window_open.notify_all();

            if (n >= 20 && (s + 1) * 10 >= next_report * n)
            {
                std::printf("  (%d/%d) articles compared, %lld pairs stored\n", s + 1, n, rows_written);
                std::fflush(stdout);
                ++next_report;
            }
        }
        for (auto &t : pool)
            t.join();

        sqlite3_stmt *mark_seen_stmt = sql_utils::prepare(db, "INSERT OR IGNORE INTO comparison_seen (file_id) VALUES (?);");
        for (const auto &file_id : file_ids)
        {
            sqlite3_bind_text(mark_seen_stmt, 1, file_id.c_str(), -1, SQLITE_STATIC);
            sqlite3_step(mark_seen_stmt);
            sqlite3_reset(mark_seen_stmt);
        }
        sqlite3_finalize(mark_seen_stmt);

        sql_utils::execute(db, "COMMIT;");

        sqlite3_finalize(insert_stmt);
        sqlite3_close(db);
    }
}
