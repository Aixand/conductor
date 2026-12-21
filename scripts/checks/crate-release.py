"""Check the component tag and registry state before any Cargo uploads."""
import argparse
import json
from pathlib import Path
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[2]


def packages(component):
    manifest = ROOT / 'workflow' / component / 'Cargo.toml'
    data = json.loads(subprocess.check_output([
        'cargo', 'metadata', '--locked', '--no-deps', '--format-version', '1',
        '--manifest-path', str(manifest),
    ]))
    return data['packages']


def available(name, version):
    request = Request(f'https://crates.io/api/v1/crates/{name}/{version}',
                      headers={'User-Agent': 'Aixand Conductor (https://github.com/Aixand/conductor)'})
    try:
        with urlopen(request, timeout=30) as res:
            return json.load(res)['version']
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def check(tag, selected, dependencies, lookup):
    component = tag.partition('/')[0]
    if component not in ('ir', 'runner') or not selected:
        raise ValueError('Select an IR or Runner version tag')
    for package in selected:
        if tag != f"{component}/v{package['version']}":
            raise ValueError(f"Tag disagrees with {package['name']} {package['version']}")
        if package['repository'] != 'https://github.com/Aixand/conductor':
            raise ValueError(f"Unexpected repository for {package['name']}")
    for package in selected:
        if lookup(package['name'], package['version']) is not None:
            raise ValueError(f"Already published: {package['name']} {package['version']}")
    for package in dependencies:
        record = lookup(package['name'], package['version'])
        if not record or record['yanked']:
            raise ValueError(f"Publish {package['name']} {package['version']} before Runner")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('tag')
    tag = parser.parse_args().tag
    component = tag.partition('/')[0]
    if component not in ('ir', 'runner'):
        parser.error('Expected ir/vVERSION or runner/vVERSION')
    selected = packages(component)
    deps = []
    if component == 'runner':
        names = {dep['name'] for dep in selected[0]['dependencies'] if dep.get('path')}
        deps = [item for item in packages('ir') if item['name'] in names]
    check(tag, selected, deps, available)
