#ifndef COMPARISON_HPP
#define COMPARISON_HPP

#include <filesystem>

namespace comparison
{
    struct Config
    {
        double comparison_score_threshold = 0.15;
        bool incremental = false;
        int threads = 0; // 0 = hardware threads - 1
    };

    void compute(const std::filesystem::path &db_path, const Config &config);
}

#endif
