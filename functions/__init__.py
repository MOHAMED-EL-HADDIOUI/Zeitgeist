"""AWS Lambda handlers for Zeitgeist ingesters.

Thin wrappers around the same `zeitgeist` code paths the CLI uses - the
deployment zip is the zeitgeist package itself (see Makefile `lambda-package`),
and terraform/core/main.tf wires these handler names to EventBridge schedules.
Not deployed yet; written for the cloud migration phase.
"""
