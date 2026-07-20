"""Packaging file used only by DataflowRunner (via --setup_file) to stage
this repo's packages onto remote Dataflow workers.

Not used by local DirectRunner mode, and not a general PyPI-publishable
package -- this exists solely so a real Dataflow job can unpickle DoFns
that import `beam_pipeline_toolkit.*` (and, for the demo, `demo.pipeline.*` /
`demo.shared.*` until those are fully migrated onto the toolkit).
"""
import setuptools

setuptools.setup(
    name="beam-repo-workerdeps",
    version="0.1.0",
    packages=setuptools.find_packages(
        include=[
            "beam_pipeline_toolkit",
            "beam_pipeline_toolkit.*",
            "demo",
            "demo.pipeline",
            "demo.pipeline.*",
            "demo.shared",
            "demo.shared.*",
        ]
    ),
)
