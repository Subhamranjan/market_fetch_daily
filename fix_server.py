from pathlib import Path
import shutil

path = Path("server.py")

if not path.exists():
    raise SystemExit("ERROR: server.py not found.")

source = path.read_text(encoding="utf-8")

duplicate_start = '''    else:
     # Existing stock candle handling.
        prepared = []
'''

duplicate_end = '''    cur.execute("""
        INSERT INTO data_ingestion_runs (
'''

if duplicate_start not in source:
    raise SystemExit(
        "ERROR: Duplicate stock block not found. "
        "No changes made."
    )

if source.count(duplicate_start) != 1:
    raise SystemExit(
        "ERROR: Expected exactly one duplicate block. "
        "No changes made."
    )

start = source.index(duplicate_start)
end = source.find(duplicate_end, start)

if end == -1:
    raise SystemExit(
        "ERROR: Could not find the end of the duplicate block. "
        "No changes made."
    )

backup = Path("server.py.backup")
shutil.copy2(path, backup)

corrected = source[:start] + source[end:]

path.write_text(corrected, encoding="utf-8")

print("Duplicate stock-handling block removed.")
print(f"Backup created: {backup}")
