"""Create a small, standalone Windows learning bundle; never mutate Bronze."""
import hashlib
import json
import shutil
import zipfile
from pathlib import Path

DEV = Path(__file__).resolve().parent


def build(destination):
    root = Path(destination)
    root.mkdir(parents=True, exist_ok=False)
    for name in ('Dockerfile', '.dockerignore', 'config/spark-defaults.conf',
                 'config/log4j2.properties', 'config/dependencies.lock.json',
                 'vendor/iceberg-spark-runtime-3.5_2.12-1.10.0.jar'):
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(DEV / name, target)
    shutil.copytree(DEV / 'learning/sql', root / 'learning/sql')
    guide = (DEV / 'learning/README.md').read_text(encoding='utf-8')
    start = guide.index('## 1. ')
    end = guide.index('## 2. ')
    guide = guide[:start] + ('## 1. Khởi động trên Windows máy mới\n\n'
        'Làm theo `../README.md`: chạy doctor, build, rồi shell bằng PowerShell. '
        'Không cần Python trên host. Chờ `spark-sql>` và `BRONZE_INPUT_ROWS = 279`, '
        'mở http://localhost:4040 trên máy mới và giữ cửa sổ SQL đang chạy.\n\n') + guide[end:]
    guide = guide.replace('D:\\lakehouse-pipelines\\silver_dev\\runtime\\lab\\warehouse', '.\\runtime\\warehouse')
    guide = guide.replace('silver_dev/runtime/lab/', 'runtime/')
    guide = guide.replace('warehouse dev trên ổ D', 'warehouse trong thư mục runtime')
    guide = guide.replace('source `data/processed`', 'ba file `inputs/`')
    guide = guide.replace('.venv/Scripts/python.exe -B -m silver_dev.lab stop',
                          'powershell -NoProfile -ExecutionPolicy Bypass -File .\\lab.ps1 stop')
    guide = guide.replace('[MY_OBSERVATIONS.md](MY_OBSERVATIONS.md)', '[MY_OBSERVATIONS.md](../MY_OBSERVATIONS.md)')
    guide = guide[:guide.index('## Trạng thái kiểm chứng')]
    guide += ('## Trạng thái kiểm chứng\n\nXem `../VALIDATION.md`. '
              'Gói portable cần được chạy trên máy mới để xác nhận SQL và Spark UI thực tế.\n')
    (root / 'learning/README.md').write_text(guide, encoding='utf-8')
    shutil.copyfile(DEV / 'learning/MY_OBSERVATIONS.md', root / 'MY_OBSERVATIONS.md')
    for source in (DEV / 'portable_src').iterdir():
        shutil.copyfile(source, root / source.name)
    inputs = json.loads((DEV / 'config/pilot-inputs.json').read_text())
    compose = (DEV / 'compose.lab.yaml').read_text()
    compose = compose.replace('silver-learning-lab', 'spark-iceberg-lab')
    compose = compose.replace('name: silver-learning\n', 'name: spark-iceberg-lab\n')
    compose = compose.replace('    pull_policy: never',
                              '    pull_policy: never\n    build:\n      context: .\n      dockerfile: Dockerfile')
    compose = compose.replace('./runtime/lab', './runtime')
    for item in inputs['inputs']:
        original = DEV.parent / item['path']
        content = original.read_bytes()
        if len(content) != item['bytes'] or hashlib.sha256(content).hexdigest() != item['sha256']:
            raise ValueError(f'Original input changed: {original}')
        relative = 'inputs/' + item['container'].removeprefix('/bronze/')
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content)
        compose = compose.replace('../' + item['path'], './' + relative)
        item['original_path'] = item.pop('path')
        item['path'] = relative
    (root / 'compose.yaml').write_text(compose, encoding='utf-8')
    (root / 'inputs/provenance.json').write_text(json.dumps(inputs, indent=2), encoding='utf-8')
    manifest = []
    for file in sorted(root.rglob('*')):
        if file.is_file() and file.name != 'MY_OBSERVATIONS.md':
            manifest.append({'path': file.relative_to(root).as_posix(), 'bytes': file.stat().st_size,
                             'sha256': hashlib.sha256(file.read_bytes()).hexdigest()})
    (root / 'checksums.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
    return root


if __name__ == '__main__':
    name = 'spark_iceberg_lab_windows_20261022'
    root = build(DEV / 'portable' / name)
    archive = root.with_suffix('.zip')
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
        for file in sorted(root.rglob('*')):
            if file.is_file():
                bundle.write(file, Path(name) / file.relative_to(root))
    print(f'{archive}: {archive.stat().st_size:,} bytes')
