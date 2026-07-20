# IAM Role Plan (Future, Not Applied)

**No IAM changes are made by this document or by this initial task.** No
real account emails, service account names, project IDs, or role bindings
are recorded here -- only categories of access that will be needed later.

## Developer / operator (the person running demos)

Needs the ability to:

- Submit a Dataflow job in the sandbox project.
- Publish synthetic events to the sandbox input topic.
- Read sanitized demo metrics and telemetry (BigQuery read, Pub/Sub
  subscribe on the telemetry subscription).
- Use the sandbox bucket's Dataflow prefixes (temp/staging/output/invalid).

This typically maps to roles such as Dataflow Developer, Pub/Sub Editor
(scoped to the two sandbox topics), BigQuery Data Viewer + Job User (scoped
to the sandbox dataset), and Storage Object Admin (scoped to the sandbox
bucket) -- to be bound to a real identity only when the sandbox project
exists, by the user or an authorized operator, not by this codebase.

## Dataflow worker service account

Needs the ability to:

- Consume from the sandbox input subscription.
- Publish to the sandbox telemetry topic.
- Write sanitized aggregate results to the two demo BigQuery tables.
- Use the staging/temp/output bucket prefixes.
- Create BigQuery write sessions/load jobs if the selected Beam
  `WriteToBigQuery` method requires them (e.g. Storage Write API).

This typically maps to a dedicated worker service account (created later,
scoped only to the sandbox project) with Pub/Sub Subscriber (input
subscription only), Pub/Sub Publisher (telemetry topic only), BigQuery Data
Editor (scoped to the sandbox dataset only), and Storage Object Admin
(scoped to the sandbox bucket only).

## Principles

- Least privilege: every binding above is scoped to specific sandbox
  resources, never project-wide `Editor`/`Owner`.
- No production project, dataset, bucket, or topic is ever referenced here.
- No real identity (user email or service account email) is written into
  this repository. Those live only in the sandbox project's own IAM
  configuration and in a local, gitignored `.env`.
