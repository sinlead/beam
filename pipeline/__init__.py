"""Apache Beam / Dataflow sandbox pipeline.

Shared transforms in this package are written to run unmodified under
``DirectRunner`` (local batch demo, used today) and ``DataflowRunner``
(future real streaming job, gated behind explicit cloud confirmation
flags — see ``scripts/submit_dataflow.py``). No business logic is
duplicated between the two modes.

All semantics here (x1-x6 metric mapping, DBT-compatible order filter,
etc.) are sandbox/demo constructs only and are not a claim of connection
to any real Cyberbiz production pipeline or dbt model.
"""
