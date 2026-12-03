Release old DAG ID source ownership after a successful parse removes or renames a DAG,
preserving historical metadata and allowing another file in the same bundle to register the released ID.
Keep ownership when parsing or serialization fails.
Support repeated renames and returning to a released ID, while rejecting IDs already owned by another source.
