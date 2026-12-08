import os
import json
import hashlib
import dlt

from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / '.env')
PROJECT_ID = os.getenv('GCP_PROJECT_ID')
DATASET = os.getenv('BIGQUERY_DATASET', 'vtc_raw')
LOCATION = os.getenv('BIGQUERY_LOCATION', 'US')
GPS_DIR = ROOT_DIR / 'data' / 'history' / 'gps'
STATE_FILE = GPS_DIR.parent / 'gps_ingestion_state.json'
BATCH_SIZE = 5000
FILES_PER_LOAD = 4


def fingerprint(path):
    digest = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def read_state():
    destination = [PROJECT_ID, DATASET, LOCATION]
    if not STATE_FILE.exists():
        return {'destination': destination, 'files': {}}
    state = json.loads(STATE_FILE.read_text(encoding='utf-8'))
    if state.get('destination') != destination or not isinstance(state.get('files'), dict):
        raise RuntimeError('Registre incompatible avec la destination actuelle.')
    return state


def save_state(state):
    tmp = STATE_FILE.with_suffix('.tmp')
    with tmp.open('w', encoding='utf-8') as f:
        json.dump(state, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(STATE_FILE)


@dlt.resource(
    name='gps_history',
    primary_key='event_id',
    write_disposition='merge',
    columns={
        'event_time': {'data_type': 'timestamp'},
        'produced_at': {'data_type': 'timestamp'},
        'ingested_at': {'data_type': 'timestamp'},
        'latitude': {'data_type': 'double'},
        'longitude': {'data_type': 'double'},
        'sequence_number': {'data_type': 'bigint'},
    },
)
def gps_history(files):
    total = 0
    batch = []
    for file in files:
        file_count = 0
        print(f'[LECTURE] {file.name}')
        with file.open('r', encoding='utf-8') as f:
            for line_number, line in enumerate(f, 1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(f'JSON invalide : {file.name}, ligne {line_number}') from error
                if not isinstance(event, dict) or not event.get('event_id'):
                    raise ValueError(f'event_id manquant : {file.name}, ligne {line_number}')
                event['source_file'] = file.name
                event['ingested_at'] = datetime.now(timezone.utc).isoformat()
                batch.append(event)
                file_count += 1
                total += 1
                if len(batch) >= BATCH_SIZE:
                    yield batch
                    batch = []
        if not file_count:
            raise ValueError(f'Fichier GPS vide : {file.name}')
        print(f'[OK] {file.name}: {file_count} positions GPS extraites')
    if batch:
        yield batch
    print(f'Total extrait : {total} positions GPS')


def main():
    if not PROJECT_ID:
        raise RuntimeError('GCP_PROJECT_ID manquant dans .env')
    files = sorted(GPS_DIR.glob('gps_*.jsonl'))
    if not files:
        raise FileNotFoundError(f'Aucun fichier GPS dans {GPS_DIR}')
    state = read_state()
    fingerprints = {file.name: fingerprint(file) for file in files}
    pending = []
    for file in files:
        previous = state['files'].get(file.name)
        if previous is None:
            pending.append(file)
        elif previous['sha256'] != fingerprints[file.name]:
            raise RuntimeError(f'Fichier deja charge mais modifie : {file.name}. '
                               'Une reconciliation explicite est necessaire.')
        else:
            print(f'[IGNORE] {file.name} deja charge')
    print(f'Projet : {PROJECT_ID} | Dataset : {DATASET}')
    print(f'Fichiers : {len(files)} | Nouveaux : {len(pending)}')
    pipeline = dlt.pipeline(
        pipeline_name='vtc_gps_history_pipeline',
        destination=dlt.destinations.bigquery(project_id=PROJECT_ID, location=LOCATION),
        dataset_name=DATASET,
        progress='log',
    )
    while pipeline.has_pending_data:
        info = pipeline.run()
        info.raise_on_failed_jobs()
    if not pending:
        print('[OK] Aucun nouveau fichier GPS.')
        return
    for start in range(0, len(pending), FILES_PER_LOAD):
        group = pending[start:start + FILES_PER_LOAD]
        info = pipeline.run(gps_history(group))
        info.raise_on_failed_jobs()
        if pipeline.has_pending_data or not info.loads_ids:
            raise RuntimeError('Chargement non confirme : registre non modifie.')
        for file in group:
            if fingerprint(file) != fingerprints[file.name]:
                raise RuntimeError(f'Fichier modifie pendant le chargement : {file.name}')
        for file in group:
            state['files'][file.name] = {
                'sha256': fingerprints[file.name],
                'loaded_at': datetime.now(timezone.utc).isoformat(),
                'load_ids': list(info.loads_ids),
            }
        save_state(state)
        print(info)
        print(f'[OK] {len(group)} fichiers enregistres dans le registre')
    print('[OK] Ingestion GPS historique terminee !')


if __name__ == '__main__':
    main()
