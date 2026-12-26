"""Collect Delta schemas from transaction logs, plus real PostgreSQL types."""
import json
from pathlib import Path
from verify import ROOT, sql

mapping = json.loads((ROOT/"config/serving/gold_tables.json").read_text())
lines = ["# Catalogue physique", "", "Les types Delta proviennent du dernier enregistrement metaData disponible dans les journaux JSON. La section SQL reflète le schéma de publication actif.", ""]
for path in sorted((ROOT/"data").rglob("_delta_log")):
    table = path.parent.relative_to(ROOT/"data").as_posix()
    if not table.startswith(("bronze/", "silver/", "gold/", "quarantine/")):
        continue
    target = mapping.get(table.removeprefix("gold/"), "")
    lines += ["## " + table, ""]
    if target:
        lines += ["Publication vers `"+target+"`.", ""]
    fields = []
    for log in sorted(path.glob("[0-9]*.json"), reverse=True):
        for line in log.open(encoding="utf8"):
            metadata = json.loads(line).get("metaData")
            if metadata:
                fields = json.loads(metadata["schemaString"])["fields"]
                break
        if fields:
            break
    if not fields:
        raise RuntimeError(f"Metadata missing in {path}. Read the Delta checkpoint with Spark.")
    lines += ["Champ | Type Spark", "---|---"]
    for f in fields:
        typ = f["type"]
        if isinstance(typ,dict):
            typ = typ["type"]
        lines.append(f"`{f['name']}` | {typ}")
    lines.append("")
lines += ["## PostgreSQL", "", "Table | Colonne | Type", "---|---|---"]
lines.extend(sql("""SELECT table_schema||'.'||table_name,column_name,data_type
FROM information_schema.columns WHERE table_schema IN
('analytics','monitoring','intelligence','predictions')
ORDER BY table_schema,table_name,ordinal_position""").splitlines())
(ROOT/"docs/data_dictionary/catalogue.md").write_text("\n".join(lines)+"\n",encoding="utf8")
print("Schemas",sum(line.startswith("## ") for line in lines)-1)
