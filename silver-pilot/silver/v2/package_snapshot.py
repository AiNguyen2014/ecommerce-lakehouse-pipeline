"""Package immutable eligible copies for the authorized ASUS test host, no credentials."""
import argparse
import hashlib
import io
import json
from pathlib import Path
import sys
import zipfile

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from v2 import core,inputs


def package(root,output,code_only=False):
    root=Path(root).resolve(); output=Path(output)
    if output.exists(): raise FileExistsError(output)
    config=core.load_config(); selected,_=inputs.select_inputs(config)
    files=set()
    for d in ([] if code_only else selected):
        inputs.validate_descriptor(d,root)
        files.update([d['path'],d['manifest_path']])
        manifest=json.loads((root/d['manifest_path']).read_text(encoding='utf8'))
        unit=next(u for u in manifest['units'] if (u['source'],u['category'])==(d['source'],d['category']))
        files.add('data/processed/'+unit['marker'])
    for path in (root/'silver-pilot/silver/v2').rglob('*'):
        if path.is_file() and path.suffix in ('.py','.json'): files.add(path.relative_to(root).as_posix())
    files.update(['silver-pilot/silver/jobs/silver_v2.py','silver-pilot/run_v2_asus.ps1'])
    if not code_only: files.update([
        'eda/reports/silver_semantic_validation_E_20261027/labelled_fixtures.jsonl',
        'eda/reports/silver_ground_truth_F_20261027/ground_truth_v1.jsonl',
        'eda/reports/silver_ground_truth_F_20261027/ground_truth_manifest.json'])
    worker=io.BytesIO()
    with zipfile.ZipFile(worker,'w',zipfile.ZIP_DEFLATED) as z:
        for p in sorted((root/'silver-pilot/silver/v2').glob('*.py')): z.write(p,'v2/'+p.name)
        # Executors need the normalizer framework that core.py imports.
        silver=root/'silver-pilot/silver'
        for p in (silver/'normalizers/__init__.py',
                  silver/'normalizers/common/__init__.py',
                  silver/'normalizers/common/value_parser.py'):
            if p.exists(): z.write(p,p.relative_to(silver).as_posix())
    worker_path='silver-pilot/silver/v2/v2_worker.zip'; worker_bytes=worker.getvalue()
    manifest={'version':core.VERSION,'eligible_files':len(selected),'verified_observations':93404,
              'sources':sorted({d['source'] for d in selected}),'bundle_kind':'CODE_ONLY_PATCH' if code_only else 'VERIFIED_SNAPSHOT',
              'files':{name:inputs.file_hash(root/name) for name in sorted(files)}}
    manifest['files'][worker_path]=hashlib.sha256(worker_bytes).hexdigest()
    output.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(output,'x',zipfile.ZIP_DEFLATED,compresslevel=6) as z:
        for name in sorted(files): z.write(root/name,name)
        z.writestr(worker_path,worker_bytes)
        z.writestr('CODE_PATCH_MANIFEST.json' if code_only else 'BUNDLE_MANIFEST.json',json.dumps(manifest,ensure_ascii=False,indent=2))
    print(json.dumps({'archive':str(output),'bytes':output.stat().st_size,'sha256':inputs.file_hash(output),'entries':len(manifest['files'])}))


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__); p.add_argument('--output',required=True,type=Path)
    p.add_argument('--repo-root',type=Path,default=Path(__file__).resolve().parents[3])
    p.add_argument('--code-only',action='store_true')
    args=p.parse_args(); package(args.repo_root,args.output,args.code_only)
