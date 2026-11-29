#!/usr/bin/env python3
"""Run one captured experiment using only local files. No database credentials."""
import argparse
from pathlib import Path
import django
from django.conf import settings
from itkd_shadow.artifact_capture import replay, verify_inputs
from windows_replay import windows_atomic_replacement

if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--inputs',type=Path,required=True,help='Approved capture inputs directory containing manifest.json')
    p.add_argument('--output',type=Path,help='New output directory (required except --verify-only)')
    p.add_argument('--verify-only',action='store_true')
    o=p.parse_args()
    if not o.verify_only and o.output is None: p.error('--output required')
    settings.configure(SECRET_KEY='local-offline-replay-not-a-server',INSTALLED_APPS=[],DATABASES={},USE_I18N=False,USE_TZ=True,TIME_ZONE='UTC')
    django.setup()
    if o.verify_only:
        m=verify_inputs(o.inputs.resolve());print('Verified input and computation code hashes:',m['command'],len(m['events']),'source calls')
    else:
        with windows_atomic_replacement():
            replay(o.inputs,o.output)
