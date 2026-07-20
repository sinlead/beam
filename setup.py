"""Packaging file used only by DataflowRunner (via --setup_file) to stage
the `pipeline` and `shared` packages onto remote Dataflow workers.

Not used by local DirectRunner mode, and not a general PyPI-publishable
package -- this exists solely so a real Dataflow job can unpickle DoFns
that import `pipeline.*` / `shared.*`.
"""
import setuptools

setuptools.setup(
    name="beam-dataflow-sandbox-workerdeps",
    version="0.1.0",
    packages=setuptools.find_packages(include=["pipeline", "pipeline.*", "shared", "shared.*"]),
)
