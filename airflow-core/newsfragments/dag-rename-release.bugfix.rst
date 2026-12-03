Release old DAG ID source ownership after a successful parse removes or renames a DAG,
preserving historical metadata and allowing another file in the same bundle to register the released ID.
Keep ownership when parsing or serialization fails.
