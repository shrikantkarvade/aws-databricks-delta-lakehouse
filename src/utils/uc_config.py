import argparse
import os


def resolve_target_table(
    default_catalog: str = "lakehouse_demo",
    default_schema: str = "silver",
    default_table: str = "events_delta",
) -> str:
    """Resolve a three-part Unity Catalog table name from CLI args, env vars, or defaults."""
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--uc-table", default=None, help="Full catalog.schema.table name")
    parser.add_argument("--catalog", default=None, help="Unity Catalog catalog name")
    parser.add_argument("--schema", default=None, help="Unity Catalog schema name")
    parser.add_argument("--table", default=None, help="Unity Catalog table name")
    args, _ = parser.parse_known_args()

    if args.uc_table and args.uc_table.strip():
        return args.uc_table.strip()

    if (env_table := os.getenv("UC_TARGET_TABLE")) and env_table.strip():
        return env_table.strip()

    catalog = (
        args.catalog
        if args.catalog and args.catalog.strip()
        else os.getenv("UC_CATALOG_NAME") or default_catalog
    ).strip()
    schema = (
        args.schema
        if args.schema and args.schema.strip()
        else os.getenv("UC_SCHEMA_NAME") or default_schema
    ).strip()
    table = (
        args.table
        if args.table and args.table.strip()
        else os.getenv("UC_TABLE_NAME") or default_table
    ).strip()

    return f"{catalog}.{schema}.{table}"