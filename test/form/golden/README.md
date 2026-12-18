# FORM golden fixtures

Golden fixtures are committed FORM files that the current implementation must continue to read correctly. Each fixture is a fixed example of a supported persistent layout.

Normal builds and tests only read these files; they never generate or overwrite them.

## Fixtures

The `form_layout_version` is defined in `form/storage/descriptor.hpp`.

| Fixture                                     | Layout | Technology   | MD5                                |
| ------------------------------------------- | ------ | ------------ | ---------------------------------- |
| `layout_0.1/dune_example_ROOT_TTREE.root`   | 0.1    | ROOT TTree   | `7cb90efd29263bf4d7dc847685c43059` |
| `layout_0.1/dune_example_ROOT_RNTUPLE.root` | 0.1    | ROOT RNTuple | `aa314ac16f406f349fdb19179860440f` |

MD5 is a checksum calculated from a file's contents. The tests check each fixture against its recorded MD5, to detect accidental changes.

## Provenance

### Layout 0.1

Layout 0.1 is FORM's initial persistent layout, introduced with Phlex v0.5.

## Fixture contents

Each fixture holds the DUNE-shaped hit example, with four creators at stage `test_stage` and three hierarchies:

- `{spill, wire, roi}`
- `{spill, wire}`
- `{spill}`

For details, see `test/form/dune_example_hit_maker.hpp`.

## Generating a fixture

Generate fixtures manually only when introducing a new layout version. Do not regenerate or overwrite an existing fixture.

The writer also runs as a regular CTest test, but it writes to the build tree (`<build-dir>/test/form/`), never to this directory.

To generate a fixture for a layout `<version>` (TECH is `ROOT_TTREE` or `ROOT_RNTUPLE`):

1. Build the fixture writer (you might skip this step if phlex package is already built):

   ```bash
   cmake --build <build-dir> --target dune_example_write_navigation_<TECH>
   ```

2. Write the files in a temporary directory:

   ```bash
   mkdir -p /tmp/golden
   cd /tmp/golden
   <build-dir>/bin/dune_example_write_navigation_<TECH> /tmp/golden/dune_example_<TECH>.root <TECH>
   ```

3. Copy the generated files into a new layout directory:

   ```bash
   mkdir -p <source-dir>/test/form/golden/layout_<version>
   cp /tmp/golden/dune_example_*.root <source-dir>/test/form/golden/layout_<version>/
   ```

4. Calculate the MD5 checksums, with `md5sum <file>` on Linux or `md5 -r <file>` on macOS.

5. Update the fixture table and provenance in this README.
   In `test/form/CMakeLists.txt`, add a test block for the new layout, following the one for layout 0.1, with the new checksums.

6. Rebuild and run the golden tests:

   ```bash
   cmake --build <build-dir>
   ctest --test-dir <build-dir> -R form_layout_ --output-on-failure
   ```

Only add fixtures for a new layout version or when there is a deliberate reason to replace an existing fixture. Existing fixtures must not be silently regenerated or overwritten. Any replacement should be explained in the corresponding change, including the reason for the replacement and the updated checksums.

## Tests

For each technology, the tests read the committed fixture with the current implementation and check:

- the descriptor: layout version and technology;
- the exact set of top-level objects in the file;
- every product's payload values, and that absent cells are reported as absent;
- the navigation tables and product dictionary.

The fixtures are not generated or modified by these tests.

## Maintenance

1. **Preserve fixtures:** do not silently regenerate or overwrite committed fixtures.
2. **Record provenance:** record the layout version and fixtures for each set.
3. **Keep old layouts testable:** retain fixtures for layout versions that remain supported.
4. **Add fixtures for new layouts:** a new persistent layout version should have its own directory and fixtures.
5. **Update checksums:** whenever a fixture is deliberately replaced, update its recorded MD5 checksum.
6. **Keep fixtures small and self-contained:** commit small fixtures directly, rather than depending on external data.
