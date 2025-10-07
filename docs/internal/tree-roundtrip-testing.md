# Tree Roundtrip Testing Guide

To validate the end-to-end tree export and regeneration workflow for every schema sample shipped with the repository, run the dedicated pytest module:

```bash
pytest tests/test_tree_roundtrip.py
```

The test suite parametrizes `test_tree_export_and_regenerate_roundtrip` over all files in `tests/samples/`, ensuring each sample schema is exercised through the round-trip pipeline.
