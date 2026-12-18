// Copyright (C) 2025 ...

// Reads a committed golden fixture with the current FORM implementation and checks its
// descriptor, its top-level objects, and every product value it was written with.
//
// usage: form_layout_golden_test <fixture.root> <technology> <layout-version> <md5>
//
// The fixture is opened read-only and never regenerated; see test/form/golden/README.md.

#include "core/cell_index.hpp"
#include "core/technology.hpp"
#include "dune_example_hit_maker.hpp"
#include "form/config.hpp"
#include "form/form_reader.hpp"
#include "form/product_with_name.hpp"
#include "navigation_check.hpp"
#include "storage/storage_reader.hpp"
#include "test/form/data_products/dune_example/hit.hpp"

#include <TFile.h>
#include <TKey.h>
#include <TMD5.h>

#include <exception>
#include <format>
#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

using namespace form::test;
using form::detail::experimental::cell_index;
using form::experimental::form_reader_interface;

namespace {

  // The example's stage; its creators and labels are spelled out in check_products.
  constexpr char const* stage = "test_stage";

  // On-disk token and top-level objects of the example's fixture. Spelled out rather than built
  // with FORM's naming functions, so a change to those functions cannot change what an existing
  // fixture is expected to contain.
  std::string token_of(std::string const& tech_string)
  {
    return tech_string == "ROOT_TTREE" ? "root_ttree" : "root_rntuple";
  }

  std::set<std::string> objects_of(std::string const& token)
  {
    return {"form_descriptor",
            "nav_" + token + "_cells_spill",
            "nav_" + token + "_cells_spill_wire",
            "nav_" + token + "_cells_spill_wire_roi",
            "nav_" + token + "_products",
            token + "__cand_hit_standard__test_stage",
            token + "__find_hits_with_gaussians__test_stage",
            token + "__fold_roi_hits__test_stage",
            token + "__fold_hits_into_vector__test_stage"};
  }

  cell_index roi_cell(unsigned int const spill, unsigned int const wire, unsigned int const roi)
  {
    return {.id = std::format("[spill:{}, wire:{}, roi:{}]", spill, wire, roi),
            .hierarchy = {{"spill", "wire", "roi"}},
            .layer_values = {spill, wire, roi}};
  }

  cell_index wire_cell(unsigned int const spill, unsigned int const wire)
  {
    return {.id = std::format("[spill:{}, wire:{}]", spill, wire),
            .hierarchy = {{"spill", "wire"}},
            .layer_values = {spill, wire}};
  }

  cell_index spill_cell(unsigned int const spill)
  {
    return {
      .id = std::format("[spill:{}]", spill), .hierarchy = {{"spill"}}, .layer_values = {spill}};
  }

  void check_md5(checker& checks, std::string const& file_name, std::string const& expected)
  {
    std::unique_ptr<TMD5> const md5{TMD5::FileChecksum(file_name.c_str())};
    std::string const found = md5 ? md5->AsString() : "unreadable";
    checks.check(found == expected,
                 std::format("MD5 is {}, expected {}; golden fixtures must not be regenerated or "
                             "replaced (see test/form/golden/README.md)",
                             found,
                             expected));
  }

  void check_descriptor(checker& checks,
                        std::string const& file_name,
                        form::technology::id const technology,
                        std::string const& layout_version,
                        std::string const& token)
  {
    std::vector<std::pair<std::string, std::string>> const expected{
      {"form_layout_version", layout_version}, {"technologies", token}};
    try {
      auto const entries =
        form::detail::experimental::storage_reader{}.read_descriptor(file_name, technology.major);
      checks.check(entries == expected,
                   std::format("the descriptor holds form_layout_version={} and technologies={}",
                               layout_version,
                               token));
    } catch (std::exception const& e) {
      checks.check(false, std::format("the descriptor can be read: {}", e.what()));
    }
  }

  // Returns false if the file cannot be opened, so the reads are skipped.
  bool check_objects(checker& checks,
                     std::string const& file_name,
                     std::set<std::string> const& expected)
  {
    std::unique_ptr<TFile> const file{TFile::Open(file_name.c_str(), "READ")};
    if (!file || file->IsZombie()) {
      checks.check(false, file_name + " opens read-only");
      return false;
    }
    std::set<std::string> found;
    for (auto const* object : *file->GetListOfKeys()) {
      auto const* key = dynamic_cast<TKey const*>(object);
      if (key == nullptr) {
        checks.check(false, std::format("'{}' is a TKey", object->GetName()));
        continue;
      }
      checks.check(key->GetCycle() == 1, std::format("'{}' is written once", key->GetName()));
      found.insert(key->GetName());
    }
    for (auto const& name : expected) {
      checks.check(found.contains(name), std::format("the fixture holds '{}'", name));
    }
    for (auto const& name : found) {
      checks.check(expected.contains(name), std::format("'{}' is an expected object", name));
    }
    return true;
  }

  // Finds the products from the file alone and reads every data cell through the navigation
  // lookup, comparing each value with the one it was written with.
  void check_products(checker& checks, std::string const& file_name)
  {
    try {
      form_reader_interface reader{{file_name}, form::experimental::config::tech_setting_config{}};

      // If `expected` is null, the read must fail with a message containing `reason`.
      auto const read = [&]<typename T>(std::string const& creator,
                                        std::string const& label,
                                        cell_index const& cell,
                                        T const* expected,
                                        std::string const& reason = {}) {
        auto const what = std::format("'{}' from '{}' at {}", label, creator, cell.id);
        form::experimental::product_with_name product{
          .label = label, .data = nullptr, .type = &typeid(T)};
        try {
          reader.read(creator, stage, cell, product);
          std::unique_ptr<T const> const value{static_cast<T const*>(product.data)};
          checks.check(expected && value && *value == *expected,
                       what + (expected ? " has the value it was written with" : " is not read"));
        } catch (std::exception const& e) {
          checks.check(!expected && std::string{e.what()}.contains(reason),
                       std::format("{}: {}", what, e.what()));
        }
      };
      std::vector<hit> const* const none = nullptr;

      for (unsigned int s = 0; s != number_of_spills; ++s) {
        for (unsigned int w = 0; w != number_of_wires; ++w) {
          for (unsigned int r = 0, rois = rois_in(s, w); r != rois; ++r) {
            auto const cell = roi_cell(s, w, r);
            auto const candidates = candidates_in_roi(s, w, r);
            auto const hits = hits_in_roi(s, w, r);
            read("cand_hit_standard", "hitCandidates", cell, &candidates);
            if (fit_succeeded(s, w, r)) {
              read("find_hits_with_gaussians", "roiHits", cell, &hits);
            } else {
              read("find_hits_with_gaussians", "roiHits", cell, none, "wrote nothing there");
            }
          }
          auto const hits = hits_on_wire(s, w);
          read("fold_roi_hits", "wireHits", wire_cell(s, w), &hits);
        }
        auto const hits = hits_in_spill(s);
        read("fold_hits_into_vector", "spillHits", spill_cell(s), &hits);
      }
      auto const missing_cell = spill_cell(number_of_spills);
      read("fold_hits_into_vector", "spillHits", missing_cell, none, "does not record the cell");
      read("fold_hits_into_vector", "noSuchProduct", spill_cell(0), none, "holds no product");
    } catch (std::exception const& e) {
      checks.check(false, std::format("the current reader opens the fixture: {}", e.what()));
    }
  }

}

int main(int const argc, char* argv[])
{
  if (argc != 5) {
    std::cerr << "usage: form_layout_golden_test <fixture.root> <technology> <layout-version> "
                 "<md5>\n";
    return 1;
  }
  std::string const file_name{argv[1]};
  std::string const tech_string{argv[2]};
  std::string const layout_version{argv[3]};
  auto const token = token_of(tech_string);

  checker checks;
  try {
    auto const technology = form::technology::from_string(tech_string);
    check_md5(checks, file_name, argv[4]);
    check_descriptor(checks, file_name, technology, layout_version, token);
    if (check_objects(checks, file_name, objects_of(token))) {
      check_products(checks, file_name);
    }
  } catch (std::exception const& e) {
    std::cerr << "error: " << e.what() << '\n';
    return 1;
  }

  if (checks.failures() != 0) {
    std::cerr << checks.failures() << " check(s) failed for layout " << layout_version
              << " golden fixture " << file_name << '\n';
    return 1;
  }
  std::cout << "layout " << layout_version << " golden fixture verified: " << file_name << '\n';
  return 0;
}
