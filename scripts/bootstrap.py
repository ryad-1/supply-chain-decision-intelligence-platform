"""Initialize secrets and permissions on a NEW local installation only."""
import argparse
import secrets
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def initialize():
    template = (ROOT / ".env.example").read_text().splitlines()
    with (ROOT / ".env").open("x", encoding="utf8") as out:
        for line in template:
            out.write(line + (secrets.token_hex(32) if line.endswith("=") else "") + "\n")


def database():
    values = dict(line.split("=",1) for line in (ROOT/".env").read_text().splitlines()
                  if "=" in line and not line.startswith("#"))
    for k in ("SUPERSET_DB_PASSWORD","SUPERSET_READER_PASSWORD"):
        if not values[k].isalnum() or len(values[k]) < 24:
            raise ValueError("Use generated credentials for a fresh install")
    if (values["POSTGRES_DB"],values["SUPERSET_DB"],values["SUPERSET_DB_USER"]) != (
            "supply_chain","superset_metadata","superset_admin"):
        raise ValueError("Only the standard bootstrap names are supported")
    sql = f"""
    CREATE ROLE superset_admin LOGIN PASSWORD '{values["SUPERSET_DB_PASSWORD"]}';
    CREATE DATABASE superset_metadata OWNER superset_admin;
    CREATE ROLE superset_reader LOGIN PASSWORD '{values["SUPERSET_READER_PASSWORD"]}';
    CREATE SCHEMA IF NOT EXISTS monitoring;
    """
    for schema in ("analytics","predictions","intelligence"):
        sql += f"""
        CREATE SCHEMA IF NOT EXISTS {schema};
        GRANT USAGE ON SCHEMA {schema} TO superset_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO superset_reader;
        ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO superset_reader;
        """
    subprocess.run(["docker","exec","-i","supply-chain-postgres","sh","-c",
                    'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'],
                   input=sql,text=True,check=True,stderr=subprocess.DEVNULL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=["env","db"])
    if parser.parse_args().step=="env":
        initialize()
    else:
        database()
