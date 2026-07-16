# Expectation Suite

This project defines its Great Expectations suite **in code**
(`quality/validations.py::build_expectation_results`) rather than as a
static JSON suite file, so the expectations stay next to the pandas
DataFrame they validate and are easy to read/modify without the full GE
DataContext/Checkpoint YAML setup. This directory is kept as the
conventional location Great Expectations suites would live in if the
project is later migrated to a full `DataContext`-based setup.
