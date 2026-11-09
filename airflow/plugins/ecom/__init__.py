"""Shared code for the platform's DAGs: hooks, notifiers, defaults and operator factories.

Airflow puts `plugins/` on sys.path, so DAGs import this as `ecom.*`. Airflow also imports
every file here at start-up while looking for plugins, so modules keep heavy imports inside
functions.
"""
