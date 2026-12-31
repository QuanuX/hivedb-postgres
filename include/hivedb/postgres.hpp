// Copyright (c) 2026 QuanuX
// SPDX-License-Identifier: AGPL-3.0-only
#pragma once
#include <hivedb/pipeline.hpp>
namespace hivedb::pipeline {
std::unique_ptr<Sink> postgres(const std::filesystem::path &unused = {});
}
