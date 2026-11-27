from thesis_ingest.core.hashing import sha256


def verify(repo, storage, dataset_id, sample=None):
    rows = repo.iter_raw_files(dataset_id)
    if sample: rows = rows[:sample]
    problems = []
    for uri, size, expected in rows:
        path = storage.path(uri)
        if not path.exists(): problems.append(f"missing: {uri}"); continue
        if path.stat().st_size != size: problems.append(f"size mismatch: {uri}")
        if sha256(path) != expected.strip(): problems.append(f"sha256 mismatch: {uri}")
    return problems
