"""python -m stream_apps <app-name>"""

import sys

from stream_apps.apps import APPS
from stream_apps.common import setup


def main() -> int:
    if len(sys.argv) != 2 or sys.argv[1] not in APPS:
        print(f"usage: python -m stream_apps <{'|'.join(APPS)}>")
        return 2
    setup(sys.argv[1])
    APPS[sys.argv[1]]()
    return 0


sys.exit(main())
