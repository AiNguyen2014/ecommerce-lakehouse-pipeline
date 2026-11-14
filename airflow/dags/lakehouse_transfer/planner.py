"""Isolate invalid unit metadata into its own mapped failure, not a batch-wide failure."""
from pathlib import Path
from crawler_orchestration import SOURCES
from lakehouse_transfer.manifest_reader import BATCH, NAME, load_batch, read_json, safe_path


def plan_batch(config, context: dict, *, selected=None, skip_ids=()) -> list:
    config.ensure_ingest_date_allowed(context['ingest_date'])
    root = safe_path(Path(context['manifest_root']), config.processed_root)
    plan = read_json(safe_path(root / 'plan.json', config.processed_root))
    if plan.get('schema_version') != 1 or not isinstance(plan.get('jobs'), list) or not plan.get('run_id'):
        raise ValueError('Invalid exact crawler batch plan')
    requested = {(item['source'], item['category']) for item in selected or []}
    seen, units = set(), []
    for job in plan['jobs']:
        source, category = job['source'], job['category']
        identity = source, category
        if (source not in SOURCES or not NAME.fullmatch(category) or identity in seen or
                job['batch_id'] != context['batch_id'] or job['ingest_date'] != context['ingest_date'] or
                job['run_id'] != plan['run_id']):
            raise ValueError('Invalid/duplicate batch plan identity')
        seen.add(identity)
        unit_id = '/'.join((source, context['ingest_date'], context['batch_id'], category))
        if (requested and identity not in requested) or unit_id in skip_ids:
            continue
        try:
            units.extend(load_batch(config, context, selected=[{'source': source, 'category': category}], _plan=plan))
        except (ValueError, OSError, KeyError, TypeError):
            prefix = f'source={source}/ingest_date={context["ingest_date"]}/batch_id={context["batch_id"]}/category={category}'
            local = config.processed_root / source / f'ingest_date={context["ingest_date"]}' / f'batch={context["batch_id"]}' / f'products_{category}.json'
            # Placeholder state is never publishable. The mapped task reloads only
            # this category and can replace the placeholder after an operator fix.
            units.append({'id': unit_id, 'source': source, 'category': category,
                          'ingest_date': context['ingest_date'], 'batch_id': context['batch_id'],
                          'local_path': str(local), 'local_size_bytes': 0, 'local_sha256': '', 'local_mtime_ns': 0,
                          'remote_prefix': prefix, 'remote_key': prefix + '/products.jsonl',
                          'planning_error': True, 'reload_context': context})
    if requested - seen:
        raise ValueError('Selected categories are absent from the batch plan')
    return units
